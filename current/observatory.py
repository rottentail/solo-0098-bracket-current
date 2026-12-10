from . import dependencies, journal, lease_store, pool_client
from .clock import milliseconds
from .database import transaction
from .errors import Fault


def job(position):
    with transaction() as db:
        row = db.execute('SELECT * FROM jobs WHERE seq=?', (position,)).fetchone()
        if row is None:
            raise Fault(404, 'unknown_job', '找不到维护请求')
        leases = db.execute('SELECT attempt,pool,epoch,issued,deadline,outcome,event,committed FROM leases '
                            'LEFT JOIN decisions USING(token) WHERE job=? ORDER BY attempt', (position,))
        result = {'job': dict(row), 'attempts': [dict(lease) for lease in leases]}
        now = milliseconds()
        current = lease_store.current(db, row)
        result['lease_live'] = row['state'] == 'leased' and current['deadline'] > now
        state_ready = row['state'] == 'ready' and row['ready_at'] <= now
        lease_expired = row['state'] == 'leased' and not result['lease_live']
        dependency_block = dependencies.block(db, position)
        block_view = {key: value for key, value in dependency_block.items()
                      if key != 'dependencies'}
        result['depends_on'] = [item['id'] for item in dependency_block['dependencies']]
        result['dependencies'] = dependency_block['dependencies']
        result['dependency_block'] = block_view
        result['blocking'] = block_view
        result['blocked'] = dependency_block['blocked']
        result['blocked_reason'] = dependency_block['reason']
        result['block_reason'] = dependency_block['reason']
        result['claimable'] = (state_ready or lease_expired) and not dependency_block['blocked']
        return result


def state():
    with transaction() as db:
        routes = [dict(row) for row in db.execute('SELECT * FROM routes ORDER BY band')]
        counts = [dict(row) for row in db.execute('SELECT band,state,COUNT(*) AS total FROM jobs GROUP BY band,state')]
        recent = [dict(row) for row in db.execute('SELECT seq,sender,band,item,state,attempt FROM jobs ORDER BY seq DESC LIMIT 12')]
        transfers = [dict(row) for row in db.execute('SELECT * FROM transfers ORDER BY opened DESC,rowid DESC LIMIT 12')]
        return {'routes':routes, 'counts':counts, 'recent':recent, 'transfers':transfers, 'head':journal.head(db)[0]}


def reconcile():
    with transaction() as db:
        position, digest = journal.head(db)
        accepted, done = db.execute("SELECT COUNT(*), COUNT(CASE WHEN state IN ('done','failed') THEN 1 END) FROM jobs").fetchone()
    witnesses = pool_client.both(position)
    for proof in witnesses:
        proof['matched'] = (proof['status'] == 'ready' and proof['digest'] == digest
                            and (proof['accepted'], proof['finished']) == (accepted, done))
    return {'fence':position, 'digest':digest, 'accepted':accepted, 'finished':done, 'pools':witnesses}
