"""按发布者、条带与闭合接收号区间撤回尚未被处理进程承接的请求。

一次撤回在单个 ``BEGIN IMMEDIATE`` 事务内完成全部范围裁决：SQLite 写锁把它
与所有领取事务线性化，因此同一任务上“领取先成立”还是“撤回先成立”只有一个
可说明的结论，且整批裁决同属一张撤回回执。
"""
import secrets

from . import bell, journal, pool_client
from .clock import milliseconds
from .config import BANDS
from .database import transaction
from .errors import Fault
from .inputs import choice, label

REASONS = (
    'unclaimed',              # 从未签发租约：撤回成立
    'already_withdrawn',       # 已被更早的同范围撤回撤下
    'claim_first_live',        # 领取事务先提交，租约仍有效：凭据与结果权保留
    'lease_expired',           # 曾被领取但当前租约已过期：保留重新领取资格
    'deferred_requeued',       # 曾以暂缓处置回到待领：保留原有处理资格
    'terminal_done',           # 已完成
    'terminal_failed',         # 已终止
    'undertaken',              # 其他已承接情形
)


def _bounded_int(data, names, field, low, high):
    for name in names:
        if name in data and data[name] is not None:
            value = data[name]
            if type(value) is not int or isinstance(value, bool) or not low <= value <= high:
                raise Fault(400, 'invalid_number', f'{field} 必须是 {low} 至 {high} 的整数')
            return value
    raise Fault(400, 'invalid_range', f'{field} 缺失')


def _parse_range(data):
    for names in (('from', 'from_seq', 'lo', 'start'), ('to', 'to_seq', 'hi', 'end')):
        for name in names:
            if name in data and data[name] is not None:
                return None  # 扁平字段优先，交由 _bounded_int 校验
    nested = data.get('range')
    if isinstance(nested, dict):
        return nested.get('from', nested.get('lo', nested.get('start'))), \
               nested.get('to', nested.get('hi', nested.get('end')))
    if isinstance(nested, (list, tuple)) and len(nested) == 2:
        return nested[0], nested[1]
    return None


def _parse_request(data):
    sender = label(data.get('sender'), '发布者')
    band = choice(data.get('band'), '条带', BANDS)
    nested = _parse_range(data)
    if nested is not None:
        lo_raw, hi_raw = nested
        lo = _bounded_int({'_lo': lo_raw}, ('_lo',), '闭合区间起点', 1, 2**63 - 1)
        hi = _bounded_int({'_hi': hi_raw}, ('_hi',), '闭合区间终点', 1, 2**63 - 1)
    else:
        lo = _bounded_int(data, ('from', 'from_seq', 'lo', 'start'), '闭合区间起点', 1, 2**63 - 1)
        hi = _bounded_int(data, ('to', 'to_seq', 'hi', 'end'), '闭合区间终点', 1, 2**63 - 1)
    if lo > hi:
        raise Fault(400, 'invalid_range', '闭合接收号区间要求起点不大于终点')
    key_value = data.get('key')
    generated = False
    if key_value is None or key_value == '':
        key_value = secrets.token_hex(12)
        generated = True
    else:
        key_value = label(key_value, '撤回回执键')
    reason = data.get('reason', '')
    if reason is None:
        reason = ''
    if not isinstance(reason, str) or len(reason) > 200:
        raise Fault(400, 'invalid_reason', '撤回说明必须是不超过 200 字的字符串')
    return sender, band, lo, hi, key_value, generated, reason


def _lease_view(lease, job_state, current_attempt, now):
    if lease is None:
        return None
    live = job_state == 'leased' and lease['attempt'] == current_attempt and now < lease['deadline']
    return {'attempt': lease['attempt'], 'pool': lease['pool'], 'epoch': lease['epoch'],
            'issued': lease['issued'], 'deadline': lease['deadline'], 'live': bool(live)}


def adjudicate(db, job, now):
    """对单个范围内任务给出唯一裁决；不做任何越界修改。"""
    seq = job['seq']
    base = {'seq': seq, 'key': job['key'], 'item': job['item'],
            'sender': job['sender'], 'band': job['band']}
    if job['state'] == 'withdrawn':
        return {**base, 'verdict': 'withdrawn', 'reason': 'already_withdrawn',
                'state': 'withdrawn', 'attempt': job['attempt'],
                'lease': None, 'outcome': None, 'result_event': None}
    # attempt=0 且仍在 ready：没有任何租约行，即“尚未被任何处理进程承接”。
    if job['attempt'] == 0 and job['state'] == 'ready':
        return {**base, 'verdict': 'withdrawn', 'reason': 'unclaimed',
                'state': 'withdrawn', 'attempt': 0,
                'lease': None, 'outcome': None, 'result_event': None}

    current = db.execute('SELECT * FROM leases WHERE job=? AND attempt=?',
                         (seq, job['attempt'])).fetchone()
    latest = current
    if latest is None:
        latest = db.execute('SELECT * FROM leases WHERE job=? ORDER BY attempt DESC LIMIT 1',
                             (seq,)).fetchone()

    reason = 'undertaken'
    outcome = None
    result_event = None
    if job['state'] in ('done', 'failed'):
        reason = 'terminal_done' if job['state'] == 'done' else 'terminal_failed'
        decision = db.execute(
            'SELECT d.outcome,d.event FROM decisions d JOIN leases l ON d.token=l.token '
            'WHERE l.job=? ORDER BY l.attempt DESC LIMIT 1', (seq,)).fetchone()
        if decision is not None:
            outcome = decision['outcome']
            result_event = decision['event']
    elif job['state'] == 'leased' and current is not None:
        reason = 'claim_first_live' if now < current['deadline'] else 'lease_expired'
    elif job['state'] == 'ready':
        # attempt>0 的 ready 只可能来自 defer：暂缓结束后仍按原规则可领。
        reason = 'deferred_requeued'

    return {**base, 'verdict': 'kept', 'reason': reason, 'state': job['state'],
            'attempt': job['attempt'],
            'lease': _lease_view(latest, job['state'], job['attempt'], now),
            'outcome': outcome, 'result_event': result_event}


def _insert_item(db, wid, item):
    lease = item['lease'] or {}
    db.execute(
        'INSERT INTO withdrawal_items(withdrawal,seq,verdict,reason,job_state,attempt,'
        'lease_pool,lease_epoch,lease_attempt,lease_issued,lease_deadline,lease_live,'
        'outcome,result_event) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
        (wid, item['seq'], item['verdict'], item['reason'], item['state'], item['attempt'],
         lease.get('pool'), lease.get('epoch'), lease.get('attempt'), lease.get('issued'),
         lease.get('deadline'), 1 if lease.get('live') else 0,
         item.get('outcome'), item.get('result_event')))


def _item_from_row(row):
    lease = None
    if row['lease_pool'] is not None:
        lease = {'attempt': row['lease_attempt'], 'pool': row['lease_pool'],
                 'epoch': row['lease_epoch'], 'issued': row['lease_issued'],
                 'deadline': row['lease_deadline'], 'live': bool(row['lease_live'])}
    return {'seq': row['seq'], 'key': None, 'item': None, 'sender': None, 'band': None,
            'verdict': row['verdict'], 'reason': row['reason'], 'state': row['job_state'],
            'attempt': row['attempt'], 'lease': lease,
            'outcome': row['outcome'], 'result_event': row['result_event']}


def _payload(row, items, replay):
    return {'id': row['id'], 'key': row['key'], 'replay': replay,
            'sender': row['sender'], 'band': row['band'],
            'from': row['lo'], 'to': row['hi'],
            'range': {'from': row['lo'], 'to': row['hi']},
            'reason': row['reason'],
            'opened': row['opened'], 'committed': row['settled'],
            'journal': row['journal_seq'],
            'summary': {'scope': row['scope_count'],
                        'withdrawn': row['withdrawn_count'],
                        'kept': row['kept_count']},
            'items': items}


def receipt_for(db, row, replay):
    rows = db.execute('SELECT * FROM withdrawal_items WHERE withdrawal=? ORDER BY seq',
                      (row['id'],)).fetchall()
    items = []
    for item_row in rows:
        item = _item_from_row(item_row)
        job = db.execute('SELECT sender,key,item,band FROM jobs WHERE seq=?',
                         (item_row['seq'],)).fetchone()
        if job is not None:
            item.update({'sender': job['sender'], 'key': job['key'],
                         'item': job['item'], 'band': job['band']})
        items.append(item)
    return _payload(row, items, replay)


def submit(data):
    sender, band, lo, hi, key_value, _generated, reason = _parse_request(data)
    now = milliseconds()
    result = None
    with transaction(write=True) as db:
        previous = db.execute('SELECT * FROM withdrawals WHERE sender=? AND key=?',
                              (sender, key_value)).fetchone()
        if previous is not None:
            if (previous['band'], previous['lo'], previous['hi']) != (band, lo, hi):
                raise Fault(409, 'withdrawal_conflict',
                             '同一撤回回执键对应不同的发布者、条带或闭合区间')
            return receipt_for(db, previous, True)

        wid = secrets.token_hex(12)
        jobs = db.execute(
            'SELECT * FROM jobs WHERE sender=? AND band=? AND seq BETWEEN ? AND ? ORDER BY seq',
            (sender, band, lo, hi)).fetchall()
        items = [adjudicate(db, job, now) for job in jobs]
        withdrawn_count = sum(item['verdict'] == 'withdrawn' for item in items)
        kept_count = len(items) - withdrawn_count

        event_position = journal.append(db, {
            'kind': 'withdraw', 'id': wid, 'sender': sender, 'key': key_value,
            'band': band, 'lo': lo, 'hi': hi,
            'items': [{'seq': item['seq'], 'verdict': item['verdict'], 'reason': item['reason']}
                      for item in items],
        })
        settled = milliseconds()
        # 先落父回执，再写逐条裁决，满足 withdrawal_items -> withdrawals 的外键。
        db.execute(
            'INSERT INTO withdrawals(id,sender,key,band,lo,hi,reason,opened,settled,'
            'journal_seq,scope_count,withdrawn_count,kept_count) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
            (wid, sender, key_value, band, lo, hi, reason, now, settled,
             event_position, len(items), withdrawn_count, kept_count))
        for item in items:
            _insert_item(db, wid, item)
            if item['verdict'] == 'withdrawn' and item['reason'] == 'unclaimed':
                db.execute("UPDATE jobs SET state='withdrawn' WHERE seq=?", (item['seq'],))
        row = db.execute('SELECT * FROM withdrawals WHERE id=?', (wid,)).fetchone()
        result = receipt_for(db, row, False)
    bell.ring()
    return result


def get(wid):
    with transaction() as db:
        row = db.execute('SELECT * FROM withdrawals WHERE id=?', (wid,)).fetchone()
        if row is None:
            raise Fault(404, 'unknown_withdrawal', '找不到撤回回执')
        return receipt_for(db, row, False)


def list_recent():
    with transaction() as db:
        rows = db.execute(
            'SELECT id,sender,key,band,lo,hi,reason,opened,settled,journal_seq,'
            'scope_count,withdrawn_count,kept_count FROM withdrawals '
            'ORDER BY settled DESC,rowid DESC LIMIT 12').fetchall()
        return {'withdrawals': [dict(row) for row in rows]}


def replicas(wid):
    with transaction() as db:
        row = db.execute('SELECT id FROM withdrawals WHERE id=?', (wid,)).fetchone()
        if row is None:
            raise Fault(404, 'unknown_withdrawal', '找不到撤回回执')
    return {'id': wid, 'pools': pool_client.withdrawal_both(wid)}
