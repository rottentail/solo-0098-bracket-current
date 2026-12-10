from . import lease_store, pool_client, routes
from .clock import milliseconds
from .config import BANDS, LEASE_MAX_MS, LEASE_MIN_MS, REPAIR_RUN_LIMIT
from .database import transaction
from .errors import Fault
from .inputs import choice, integer

ELIGIBLE = '''SELECT j.* FROM jobs j LEFT JOIN leases l ON l.job=j.seq AND l.attempt=j.attempt
WHERE j.band=? AND j.seq<=? AND j.kind=? AND ((j.state='ready' AND j.ready_at<=?) OR
                                 (j.state='leased' AND l.deadline<=?)) ORDER BY j.seq LIMIT 1'''


def choose(db, band, head, now):
    """在当前可见前缀内按类别选取可领取项。

    补修可以优先，但同类连续有效发放不超过 REPAIR_RUN_LIMIT 次；只要还有
    可领取的普通整理，第 REPAIR_RUN_LIMIT+1 次必须让给普通整理。普通整理
    缺席时补修继续发放，避免热索引补修被无限延后；暂缓中的项因 ready_at
    未到而天然不参与选取。补修排头后的等待上限与连续补修上限同源，因此该
    规则同时保证排头补修至多再等四次有效发放。
    """
    repair_run = db.execute('SELECT repair_run FROM fairness WHERE band=?', (band,)).fetchone()[0]
    repair = db.execute(ELIGIBLE, (band, head, 'repair', now, now)).fetchone()
    ordinary = db.execute(ELIGIBLE, (band, head, 'ordinary', now, now)).fetchone()
    # 连续补修未达上限，或没有可领取的普通整理来插队时，补修优先。
    if repair is not None and (repair_run < REPAIR_RUN_LIMIT or ordinary is None):
        return repair, repair_run + 1
    # 否则交给普通整理（此时 ordinary 必非空），计数归零。
    if ordinary is not None:
        return ordinary, 0
    return None, repair_run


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
            job, repair_run = choose(db, band, proof['head'], now)
            if job is not None:
                # 只有真正发出凭据的有效领取才推进份额计数，空门不影响下一次选择。
                db.execute('UPDATE fairness SET repair_run=? WHERE band=?', (repair_run, band))
            return {'lease': lease_store.issue(db, job, route, now, duration) if job else None,
                    'route': route, 'visible_through': proof['head']}
    raise Fault(409, 'route_moving', '线路正在变化，请重新领取')
