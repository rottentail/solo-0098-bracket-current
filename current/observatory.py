from . import journal, lease_store, pool_client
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
        result['claimable'] = row['state'] == 'ready' and row['ready_at'] <= now or row['state'] == 'leased' and not result['lease_live']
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


def freeze():
    """Reconcile against counts that are pinned to the journal position itself.

    ``reconcile`` reads the live desk counts and then asks the pools, so a write
    arriving in between makes the comparison fail even though both volumes are
    in step. This variant derives the accepted and finished counts from the
    frozen prefix, so continuous intake cannot invalidate the boundary that the
    caller is trying to check.
    """
    with transaction() as db:
        position, digest = journal.head(db)
        accepted = db.execute('SELECT COUNT(*) FROM jobs WHERE seq<=?', (position,)).fetchone()[0]
        # A finish is a journal event. Counting finished jobs by their *event*
        # position matches what the pools count in their copied log, while a
        # job that finishes after the fence is correctly excluded here.
        done = db.execute('SELECT COUNT(*) FROM decisions WHERE event IS NOT NULL AND event<=?',
                          (position,)).fetchone()[0]
    witnesses = pool_client.both(position)
    for proof in witnesses:
        proof['matched'] = (proof['status'] == 'ready' and proof['digest'] == digest
                            and (proof['accepted'], proof['finished']) == (accepted, done))
    return {'fence':position, 'digest':digest, 'accepted':accepted, 'finished':done,
            'pools':witnesses, 'frozen':True}

