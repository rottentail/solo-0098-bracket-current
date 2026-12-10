from . import lease_store, pool_client, routes
from .clock import milliseconds
from .config import BANDS, LEASE_MAX_MS, LEASE_MIN_MS
from .database import transaction
from .errors import Fault
from .inputs import choice, integer

ELIGIBLE = '''SELECT j.* FROM jobs j LEFT JOIN leases l ON l.job=j.seq AND l.attempt=j.attempt
WHERE j.band=? AND j.seq<=? AND ((j.state='ready' AND j.ready_at<=?) OR
                                 (j.state='leased' AND l.deadline<=?))
  AND NOT EXISTS (
      SELECT 1 FROM job_deps d
      JOIN jobs p ON p.seq = d.prerequisite
      LEFT JOIN leases pl ON pl.job = p.seq AND pl.attempt = p.attempt
      LEFT JOIN decisions pd ON pd.token = pl.token
      WHERE d.job = j.seq
        AND (p.state <> 'done'
             OR pd.outcome <> 'done'
             OR pd.event IS NULL
             OR pd.event > ?)
  )
ORDER BY j.seq LIMIT 1'''


def claim(data):
    band = choice(data.get('band'), '条带', BANDS)
    duration = integer(data.get('lease_ms', 3000), '租约毫秒数', LEASE_MIN_MS, LEASE_MAX_MS)
    for _ in range(4):
        route = routes.read(band)
        proof = pool_client.witness(route['pool'])
        with transaction(write=True) as db:
            if routes.lookup(db, band) != route:
                continue
            if proof['status'] == 'offline':
                raise Fault(503, 'issuer_offline', '当前发放线路不可达')
            now = milliseconds()
            job = db.execute(ELIGIBLE, (band, proof['head'], now, now, proof['head'])).fetchone()
            return {'lease': lease_store.issue(db, job, route, now, duration) if job else None,
                    'route': route, 'visible_through': proof['head']}
    raise Fault(409, 'route_moving', '线路正在变化，请重新领取')
