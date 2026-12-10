from . import journal, lease_store, pool_client
from .clock import milliseconds
from .database import transaction
from .errors import Fault


def lineage(db, row):
    chain = []
    current = row
    while current is not None and current['parent'] is not None:
        parent = db.execute('SELECT * FROM jobs WHERE seq=?', (current['parent'],)).fetchone()
        if parent is None:
            break
        chain.append({'id': parent['seq'], 'item': parent['item'], 'state': parent['state'],
                      'via_op': current['redispatch_op']})
        current = parent
    chain.reverse()
    return {'root': row['root'], 'depth': len(chain), 'ancestors': chain}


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
        result['claimable'] = row['state'] == 'ready' and row['ready_at'] <= now or row['state'] == 'leased' and not result['lease_live']
        result['lineage'] = lineage(db, row)
        result['redispatches'] = [dict(item) for item in db.execute(
            'SELECT op,origin,derived,item,opened,event FROM redispatches WHERE origin=? ORDER BY opened',
            (position,))]
        return result


def state():
    with transaction() as db:
        routes = [dict(row) for row in db.execute('SELECT * FROM routes ORDER BY band')]
        counts = [dict(row) for row in db.execute('SELECT band,state,COUNT(*) AS total FROM jobs GROUP BY band,state')]
        recent = [dict(row) for row in db.execute('SELECT seq,sender,band,item,state,attempt,root,parent FROM jobs ORDER BY seq DESC LIMIT 12')]
        transfers = [dict(row) for row in db.execute('SELECT * FROM transfers ORDER BY opened DESC,rowid DESC LIMIT 12')]
        redispatches = [dict(row) for row in db.execute(
            'SELECT op,origin,derived,item,opened,event FROM redispatches ORDER BY opened DESC,rowid DESC LIMIT 12')]
        return {'routes':routes, 'counts':counts, 'recent':recent, 'transfers':transfers,
                'redispatches':redispatches, 'head':journal.head(db)[0]}


def reconcile():
    with transaction() as db:
        position, digest = journal.head(db)
        accepted, done = db.execute("SELECT COUNT(*), COUNT(CASE WHEN state IN ('done','failed') THEN 1 END) FROM jobs").fetchone()
        redispatched = db.execute('SELECT COUNT(*) FROM redispatches').fetchone()[0]
    witnesses = pool_client.both(position)
    for proof in witnesses:
        proof['matched'] = (proof['status'] == 'ready' and proof['digest'] == digest
                            and (proof['accepted'], proof['finished'], proof.get('redispatched'))
                            == (accepted, done, redispatched))
    return {'fence':position, 'digest':digest, 'accepted':accepted, 'finished':done,
            'redispatched':redispatched, 'pools':witnesses}
