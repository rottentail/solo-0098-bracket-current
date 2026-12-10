"""凭据续期（可重投、幂等、有累计上限）。

协议：
    POST /api/renew
    {"token": "<领取凭据>", "renew_key": "<本次续期操作的客户端键>",
     "extend_ms": <在当前截止上追加的毫秒数>}

语义：
- 续期只改写同一凭据（token）的截止时刻，不更换凭据、尝试号、签发线路与代次，
  因此随后的 /api/settle 仍按同一次领取登记结果。
- 必须在该凭据当前截止之前完成；切换线路不使旧凭据失效，也不改变其归属。
- 同一 (token, renew_key) 是同一个续期操作：重投返回首次结果（replay=true，
  同一个新截止）；同键重投内容不一致返回 409 renewal_conflict。
- 同一凭据所有已成立续期的延长量累计不得超过初次领取时长的 RENEW_CAP_FACTOR 倍。
- 所有裁决都在 BEGIN IMMEDIATE 写事务内重读当前状态，与领取/处置串行化：
  新尝试一旦签发，旧凭据的迟到续期得到 lease_superseded，不能复活。
"""
import hashlib
import json

from .clock import milliseconds
from .config import RENEW_CAP_FACTOR, RENEW_EXTEND_MAX_MS, RENEW_EXTEND_MIN_MS
from .database import transaction
from .errors import Fault
from .inputs import integer, label

# 兼容不同客户端命名的操作键与延长量字段；主协议使用 renew_key / extend_ms。
OP_KEY_FIELDS = ('renew_key', 'renew_id', 'op_key', 'op_id', 'operation_id',
                 'idempotency_key', 'idem_key', 'request_id', 'op', 'key')
EXTEND_FIELDS = ('extend_ms', 'extension_ms', 'add_ms', 'delta_ms', 'extend',
                 'lease_ms', 'duration_ms', 'ttl_ms', 'renew_ms')


def _operation_key(data, token, extend):
    for field in OP_KEY_FIELDS:
        value = data.get(field)
        if value is not None:
            return label(value, '续期操作键')
    # 客户端未提供操作键时，用规范化内容派生稳定键：相同请求的重投自然收敛为同一操作。
    fingerprint = hashlib.sha256(f'{token}\x1f{extend}'.encode('utf-8')).hexdigest()[:24]
    return f'auto-{fingerprint}'


def _extend_amount(data):
    for field in EXTEND_FIELDS:
        if field in data and data[field] is not None:
            return integer(data[field], '续期延长毫秒数',
                           RENEW_EXTEND_MIN_MS, RENEW_EXTEND_MAX_MS)
    raise Fault(400, 'invalid_number', '续期必须提供 extend_ms（在当前截止上追加的毫秒数）')


def _content_digest(token, extend):
    canonical = json.dumps({'token': token, 'extend_ms': extend},
                           sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


def _receipt(job, lease, row, replay, now, renewed_total):
    initial = lease['initial_ms'] or (lease['deadline'] - lease['issued'])
    return {
        'id': job['seq'],
        'token': lease['token'],
        'attempt': lease['attempt'],
        'pool': lease['pool'],
        'epoch': lease['epoch'],
        'op': row['op_id'],
        'sequence': row['seq'],
        'replay': replay,
        'extend_ms': row['extend_ms'],
        'initial_ms': initial,
        'cap_factor': RENEW_CAP_FACTOR,
        'cap_extend_ms': RENEW_CAP_FACTOR * initial,
        'renewed_ms': renewed_total,
        'previous_deadline': row['before_deadline'],
        'deadline': row['after_deadline'],
        'committed': row['committed'],
        'now': now,
    }


def renew(data):
    token = label(data.get('token'), '领取凭据')
    extend = _extend_amount(data)
    op_id = _operation_key(data, token, extend)
    digest = _content_digest(token, extend)

    with transaction(write=True) as db:
        now = milliseconds()
        prior = db.execute('SELECT * FROM renewals WHERE token=? AND op_id=?',
                           (token, op_id)).fetchone()
        if prior is not None and (prior['extend_ms'] != extend or prior['digest'] != digest):
            raise Fault(409, 'renewal_conflict',
                        '同一续期操作键的重投内容与首次请求不一致，已保留首次续期结果',
                        details={
                            'op': op_id,
                            'conflict': 'content_mismatch',
                            'existing': {'extend_ms': prior['extend_ms'],
                                         'deadline': prior['after_deadline'],
                                         'digest': prior['digest']},
                            'incoming': {'extend_ms': extend, 'digest': digest},
                        })

        lease = db.execute('SELECT * FROM leases WHERE token=?', (token,)).fetchone()
        if lease is None:
            raise Fault(404, 'unknown_lease', '找不到领取凭据')
        job = db.execute('SELECT * FROM jobs WHERE seq=?', (lease['job'],)).fetchone()
        if job is None:
            raise Fault(404, 'unknown_job', '找不到维护请求')

        if prior is not None:
            # 已成立的同一操作：无论凭据当前状态如何，都返回首次登记的那个新截止。
            total_row = db.execute('SELECT COALESCE(SUM(extend_ms), 0) AS total FROM renewals '
                                   'WHERE token=? AND seq<=?', (token, prior['seq'])).fetchone()
            return _receipt(job, lease, prior, True, now, total_row['total'])

        # 竞争裁决闸门：以下检查与 claim 的重新签发、settle 的处置共用同一把写锁，
        # 且都在本事务内读取最新已提交状态。
        if lease['attempt'] != job['attempt']:
            raise Fault(409, 'lease_superseded',
                        '该凭据已被同一次任务的新尝试取代，迟到续期不能复活旧凭据',
                        details={'job': job['seq'], 'token_attempt': lease['attempt'],
                                 'current_attempt': job['attempt']})
        if job['state'] != 'leased':
            raise Fault(409, 'lease_resolved',
                        f'凭据所属任务当前状态为 {job["state"]}，凭据已结束，不能续期',
                        details={'job': job['seq'], 'state': job['state']})
        if now >= lease['deadline']:
            raise Fault(409, 'lease_elapsed',
                        '领取凭据已过当前截止，不能续期；到期后请重新领取',
                        details={'job': job['seq'], 'deadline': lease['deadline'], 'now': now})

        initial = lease['initial_ms'] or (lease['deadline'] - lease['issued'])
        cap_extend = RENEW_CAP_FACTOR * initial
        totals = db.execute('SELECT COALESCE(SUM(extend_ms), 0) AS total, COUNT(*) AS n '
                           'FROM renewals WHERE token=?', (token,)).fetchone()
        already = totals['total']
        if already + extend > cap_extend:
            raise Fault(409, 'renewal_cap_exceeded',
                        f'累计续期延长 {already + extend}ms 超过初次领取时长 {initial}ms 的 '
                        f'{RENEW_CAP_FACTOR} 倍上限 {cap_extend}ms',
                        details={'job': job['seq'], 'initial_ms': initial,
                                 'cap_factor': RENEW_CAP_FACTOR,
                                 'cap_extend_ms': cap_extend,
                                 'renewed_ms': already,
                                 'requested_extend_ms': extend,
                                 'remaining_extend_ms': max(0, cap_extend - already)})

        seq = totals['n'] + 1
        before = lease['deadline']
        after = before + extend
        db.execute('INSERT INTO renewals(token, op_id, seq, extend_ms, digest, '
                   'before_deadline, after_deadline, committed) VALUES(?,?,?,?,?,?,?,?)',
                   (token, op_id, seq, extend, digest, before, after, now))
        db.execute('UPDATE leases SET deadline=? WHERE token=?', (after, token))
        row = db.execute('SELECT * FROM renewals WHERE token=? AND op_id=?',
                         (token, op_id)).fetchone()
        return _receipt(job, lease, row, False, now, already + extend)
