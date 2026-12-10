from . import lifecycle, lease_store, pool_client, routes
from .clock import milliseconds
from .config import BANDS, LEASE_MAX_MS, LEASE_MIN_MS
from .database import transaction
from .errors import Fault
from .inputs import choice, integer


def claim(data):
    band = choice(data.get('band'), '条带', BANDS)
    duration = integer(data.get('lease_ms', 3000), '租约毫秒数', LEASE_MIN_MS, LEASE_MAX_MS)
    for _ in range(4):
        route = routes.read(band)
        proof = pool_client.witness(route['pool'])
        with transaction(write=True) as db:
            # 代次/归属在写锁内重读：与交接激活的提交串行，防止跨代发放。
            if routes.lookup(db, band) != route:
                continue
            if proof['status'] == 'offline':
                raise Fault(503, 'issuer_offline', '当前发放线路不可达')
            now = milliseconds()
            # 可领取谓词来自 lifecycle 同一张真值表（SQL 形式见 CLAIM_CANDIDATE_SQL）。
            job = db.execute(lifecycle.CLAIM_CANDIDATE_SQL,
                             (band, proof['head'], now, now)).fetchone()
            if job is not None:
                current = (None if job['current_deadline'] is None else
                           {'deadline': job['current_deadline'], 'attempt': job['current_attempt']})
                verdict = lifecycle.claim_verdict(job, current, now)
                if not verdict.claimable:
                    # SQL 与规则真值表不一致时绝不发放（防御性同一口径闸门）。
                    job = None
            return {'lease': lease_store.issue(db, job, route, now, duration) if job else None,
                    'route': route, 'visible_through': proof['head']}
    raise Fault(409, 'route_moving', '线路正在变化，请重新领取')
