from . import bell, journal, waiting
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
        lease = db.execute('SELECT * FROM leases WHERE token=?', (token,)).fetchone()
        if not lease:
            raise Fault(404, 'unknown_lease', '找不到领取凭据')
        job = db.execute('SELECT * FROM jobs WHERE seq=?', (lease['job'],)).fetchone()
        old = db.execute('SELECT * FROM decisions WHERE token=?', (token,)).fetchone()
        if old:
            if (old['outcome'], old['delay']) != (outcome, delay):
                raise Fault(409, 'outcome_conflict', '该凭据已有不同的处置结果')
            return receipt(lease, old, True)
        now = milliseconds()
        if job['state'] != 'leased' or lease['attempt'] != job['attempt'] or now >= lease['deadline']:
            raise Fault(409, 'lease_elapsed', '领取凭据已失效')
        event = None
        if outcome != 'defer':
            event = journal.append(db, {'kind':'finish', 'job':job['seq'], 'outcome':outcome,
                                        'attempt':lease['attempt'], 'pool':lease['pool'], 'epoch':lease['epoch']})
        db.execute('UPDATE jobs SET state=?,ready_at=? WHERE seq=?',
                   ('ready' if outcome == 'defer' else outcome, now + delay, job['seq']))
        db.execute('INSERT INTO decisions VALUES(?,?,?,?,?)', (token, outcome, delay, now, event))
    if event is not None:
        bell.ring()
    if outcome == 'defer':
        waiting.notify(job['band'])
    return receipt(lease, {'outcome':outcome, 'committed':now, 'event':event}, False)


def receipt(lease, result, replay):
    return {'id':lease['job'], 'outcome':result['outcome'], 'committed':result['committed'],
            'event':result['event'], 'pool':lease['pool'], 'epoch':lease['epoch'], 'replay':replay}
