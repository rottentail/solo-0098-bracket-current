from . import bell, journal, lifecycle
from .clock import milliseconds
from .config import DEFER_MAX_MS
from .database import transaction
from .errors import Fault
from .inputs import choice, integer, label

OUTCOMES = ('done', 'failed', 'defer')


def settle(data):
    token = label(data.get('token'), '领取凭据')
    outcome = choice(data.get('outcome'), '处置结果', OUTCOMES)
    delay = integer(data.get('delay_ms', 0), '暂缓毫秒数', 0, DEFER_MAX_MS if outcome == 'defer' else 0)
    with transaction(write=True) as db:
        # 所有事实都在同一个 BEGIN IMMEDIATE 写事务内读取，裁决与提交之间
        # 不会插入领取重签或交接推进（写锁串行化所有状态变化）。
        lease = db.execute('SELECT * FROM leases WHERE token=?', (token,)).fetchone()
        job = db.execute('SELECT * FROM jobs WHERE seq=?', (lease['job'],)).fetchone() if lease else None
        old = db.execute('SELECT * FROM decisions WHERE token=?', (token,)).fetchone() if lease else None
        now = milliseconds()
        verdict = lifecycle.settle_verdict(
            lease=lease, job=job, decision=old, outcome=outcome, delay=delay, now=now)

        if verdict.kind == lifecycle.REPLAY_SAME:
            # 既有回执重投：原样返回，绝不重复追加事件或改写结果。
            return receipt(lease, old, True)
        if verdict.kind == lifecycle.REPLAY_CONFLICT:
            raise Fault(verdict.status, verdict.code, '该凭据已有不同的处置结果')
        if verdict.kind == 'reject':
            if verdict.code == lifecycle.UNKNOWN_LEASE_CODE:
                raise Fault(404, 'unknown_lease', '找不到领取凭据')
            raise Fault(verdict.status, verdict.code, '领取凭据已失效')

        # verdict.kind == ACCEPT：事实与时间裁决通过，按裁决结果提交唯一结果。
        event = None
        if outcome != 'defer':
            event = journal.append(db, lifecycle.finish_event(lease, outcome))
        db.execute('UPDATE jobs SET state=?,ready_at=? WHERE seq=?',
                   ('ready' if outcome == 'defer' else outcome, now + delay, job['seq']))
        db.execute('INSERT INTO decisions VALUES(?,?,?,?,?)', (token, outcome, delay, now, event))
    if event is not None:
        bell.ring()
    return receipt(lease, {'outcome': outcome, 'committed': now, 'event': event}, False)


def receipt(lease, result, replay):
    return {'id': lease['job'], 'outcome': result['outcome'], 'committed': result['committed'],
            'event': result['event'], 'pool': lease['pool'], 'epoch': lease['epoch'], 'replay': replay}
