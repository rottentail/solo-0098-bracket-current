from . import lease_store, pool_client, routes, waiting
from .clock import milliseconds
from .config import BANDS, LEASE_MAX_MS, LEASE_MIN_MS, WAIT_MAX_MS
from .database import transaction
from .errors import ClientGone, Fault
from .inputs import choice, integer

ELIGIBLE = '''SELECT j.* FROM jobs j LEFT JOIN leases l ON l.job=j.seq AND l.attempt=j.attempt
WHERE j.band=? AND j.seq<=? AND ((j.state='ready' AND j.ready_at<=?) OR
                                 (j.state='leased' AND l.deadline<=?)) ORDER BY j.seq LIMIT 1'''


def attempt(band, duration):
    """按当时线路做一次权威发放；空条带返回 lease 为 None。"""
    for _ in range(4):
        route = routes.read(band)
        proof = pool_client.witness(route['pool'])
        with transaction(write=True) as db:
            if routes.lookup(db, band) != route:
                continue
            if proof['status'] == 'offline':
                raise Fault(503, 'issuer_offline', '当前发放线路不可达')
            now = milliseconds()
            job = db.execute(ELIGIBLE, (band, proof['head'], now, now)).fetchone()
            return {'lease': lease_store.issue(db, job, route, now, duration) if job else None,
                    'route': route, 'visible_through': proof['head']}
    raise Fault(409, 'route_moving', '线路正在变化，请重新领取')


def peek(band):
    """只读预检：可能有可领取任务时才让等待者进入写事务，避免空等占用登记入口。"""
    route = routes.read(band)
    proof = pool_client.witness(route['pool'])
    if proof['status'] != 'ready':
        return True
    with transaction() as db:
        if routes.lookup(db, band) != route:
            return True
        now = milliseconds()
        return db.execute(ELIGIBLE, (band, proof['head'], now, now)).fetchone() is not None


def claim(data, alive=None):
    band = choice(data.get('band'), '条带', BANDS)
    duration = integer(data.get('lease_ms', 3000), '租约毫秒数', LEASE_MIN_MS, LEASE_MAX_MS)
    wait = integer(data.get('wait_ms', 0), '等待毫秒数', 0, WAIT_MAX_MS)
    result = attempt(band, duration)
    if wait == 0 or result['lease'] is not None:
        return result
    deadline = milliseconds() + wait
    with waiting.waiter(band) as condition:
        while milliseconds() < deadline:
            waiting.pause(condition, deadline - milliseconds())
            if alive is not None and not alive():
                raise ClientGone()
            if peek(band):
                result = attempt(band, duration)
                if result['lease'] is not None:
                    return result
        if alive is not None and not alive():
            raise ClientGone()
        # 等待结束时再按当时线路权威核对一次，空回也以最终线路为准
        return attempt(band, duration)
