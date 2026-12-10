"""The rolling replacement engine.

One rule fixes the order: a pool is never stopped while it still owns a band.
For each side, every band it currently serves is first moved to the opposite
side and the opposite side is proven able to issue (readiness per band plus one
real claim and settle). Only then is the container touched. A credential taken
from the old side before the drain is settled while that container is down,
proving the old line still delivers results inside the stopped window. The
requested layout is restored at the end and every version and route is read
back from the running system.

Nothing depends on in-memory state from a previous run. If a run stops at a
health failure, its side is rolled back to the last good image, and running the
entry again with the same request continues from the observed live state.
"""
import copy
import time

from current.config import BANDS, POOLS



class RolloutFault(Exception):
    def __init__(self, code, message, report=None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.report = report or {}


def other(pool):
    return POOLS[1] if pool == POOLS[0] else POOLS[0]


def target_for(plan, pool):
    return plan['reed_version'] if pool == POOLS[0] else plan['mist_version']


class Engine:
    def __init__(self, runtime, desk, plan, checkpoint=None, health_seconds=60, log=print):
        self.runtime = runtime
        self.desk = desk
        self.plan = plan
        self.checkpoint = checkpoint
        self.health_seconds = health_seconds
        self.log = log
        self.events = []
        self.trail = {}

    # -- observation ----------------------------------------------------
    def note(self, kind, **fields):
        event = {'at': time.time_ns() // 1_000_000, 'kind': kind, **fields}
        self.events.append(event)
        self.log('[' + kind + '] ' + ' '.join(f'{key}={value}' for key, value in fields.items()))
        return event

    def stamp(self, pool, seconds=2):
        deadline = time.monotonic() + seconds
        while True:
            stamp, status = self.runtime.stamp(pool)
            if status == 200 or time.monotonic() >= deadline:
                return stamp, status
            time.sleep(.05)

    def healthy(self, pool):
        stamp, status = self.stamp(pool, 1)
        return stamp if status == 200 and stamp.get('health') == 'ok' else None

    def routes(self):
        return {band: row['pool'] for band, row in self.desk.routes().items()}

    def report(self):
        return {'events':list(self.events), 'trail':copy.deepcopy(self.trail)}

    # -- moving a band ---------------------------------------------------
    def ensure_route(self, band, pool, seconds=25):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if self.routes()[band] == pool:
                return
            ticket = self.desk.crossing(band, pool)
            while time.monotonic() < deadline:
                status, payload, _ = self.desk.activate(ticket['id'])
                if status == 200:
                    break
                code = payload.get('code')
                if code == 'stale_transfer':
                    break
                if code == 'candidate_unverified':
                    time.sleep(.05)
                    continue
                raise RolloutFault('activate_failed', f'{band} 换到 {pool} 失败：{payload}',
                                   self.report())
        raise RolloutFault('route_timeout', f'{band} 未在 {seconds} 秒内换到 {pool}', self.report())

    def ready_to_issue(self, band):
        status, payload = self.desk.check(band)
        if status != 200:
            raise RolloutFault('check_failed', f'{band} 发放核对失败：{payload}', self.report())
        return payload

    def prove_issuing(self, bands, pool):
        """The opposite side must be able to issue each band before this side stops."""
        seen = {}
        for band in bands:
            payload = self.ready_to_issue(band)
            if payload['route']['pool'] != pool or not payload['issuer_ready']:
                raise RolloutFault('other_side_not_issuing',
                                   f'{band} 换到 {pool} 后仍由 {payload["route"]["pool"]} 签发或不可达',
                                   self.report())
            seen[band] = {'epoch':payload['route']['epoch'], 'visible_through':payload['visible_through']}
        live = None
        status, payload = self.desk.claim(bands[0], 2000) if bands else (204, {})
        if status == 200 and payload.get('lease'):
            lease = payload['lease']
            if lease['pool'] != pool:
                raise RolloutFault('other_side_claim_wrong',
                                   f'{bands[0]} 领取由 {lease["pool"]} 发放，不是 {pool}', self.report())
            self.desk.settle(lease['token'], 'defer', 0)
            live = {'band':bands[0], 'job':lease['id'], 'pool':lease['pool'],
                    'epoch':lease['epoch'], 'attempt':lease['attempt'], 'returned':True}
        self.note('issue_proved', pool=pool, bands=bands, live_claim=live)
        return {'bands':seen, 'live_claim':live}

    # -- taking the old-line cargo ---------------------------------------
    def hold_old_lease(self, pool, bands, seconds=8):
        """Take one credential this side still serves, before its bands move.

        A fresh intake is only claimable once the serving pool has copied the
        journal up to it, so this waits for the pool's visible boundary rather
        than assuming immediate visibility.
        """
        serial = time.time_ns()
        for index, band in enumerate(bands):
            key = f'rollout-{serial}-{index}'
            receipt = self.desk.intake('rollout', key, band, f'index-{key}')
            deadline = time.monotonic() + seconds
            reason = 'no_pending_work'
            while time.monotonic() < deadline:
                status, payload = self.desk.claim(band, 14_000)
                lease = payload.get('lease') if status == 200 else None
                if status != 200:
                    reason = payload.get('code')
                    time.sleep(.03)
                    continue
                if lease is None:
                    reason = 'not_visible_yet'
                    time.sleep(.03)
                    continue
                if lease['pool'] == pool:
                    self.note('old_lease_held', pool=pool, band=band, job=lease['id'],
                              attempt=lease['attempt'], epoch=lease['epoch'],
                              token=lease['token'][:10], deadline=lease['deadline'])
                    return {'band':band, 'lease':lease}
                self.desk.settle(lease['token'], 'defer', 0)
            self.note('old_lease_skipped', pool=pool, band=band, reason=reason)
        return None

    def deliver_while_stopped(self, held, pool):
        if held is None:
            self.note('old_lease_absent', pool=pool)
            return {'tested':False, 'reason':'该侧当时没有可领取的工作'}
        stamp, status = self.stamp(pool, .25)
        if status == 200:
            raise RolloutFault('stop_ineffective',
                               f'{pool} 在旧凭据交付时仍可应答，停止没有生效', self.report())
        started = time.time_ns() // 1_000_000
        status, payload, _ = self.desk.settle(held['lease']['token'], 'done')
        elapsed = time.time_ns() // 1_000_000 - started
        if status != 200:
            raise RolloutFault('old_lease_lost',
                               f'{pool} 停止期间旧凭据未能登记结果：HTTP {status} {payload}',
                               self.report())
        if payload['pool'] != pool or payload['epoch'] != held['lease']['epoch']:
            raise RolloutFault('old_lease_misfiled', f'旧凭据被记到 {payload}', self.report())
        if payload.get('replay'):
            raise RolloutFault('old_lease_replayed', f'旧凭据没有产生新结果：{payload}', self.report())
        self.note('old_lease_delivered', pool=pool, job=held['lease']['id'],
                  epoch=payload['epoch'], stopped_ms=elapsed)
        return {'tested':True, 'pool':pool, 'band':held['band'], 'job':held['lease']['id'],
                'epoch':payload['epoch'], 'attempt':held['lease']['attempt'],
                'settled_while_stopped':True, 'elapsed_ms':elapsed}

    # -- one side --------------------------------------------------------
    def roll_side(self, pool):
        wanted = target_for(self.plan, pool)
        stamp, status = self.stamp(pool, 3)
        if status != 200:
            self.note('side_unreachable', pool=pool)
            self.recover_side(pool)
            stamp, status = self.stamp(pool, 5)
        current = stamp.get('version')
        if status == 200 and stamp.get('health') == 'ok':
            self.checkpoint.good(pool, current)
        if current == wanted and status == 200 and stamp.get('health') == 'ok':
            self.note('side_already_current', pool=pool, version=current)
            return {'pool':pool, 'skipped':True, 'version':current}
        if current is None:
            raise RolloutFault('side_unknown', f'{pool} 停止中且没有可恢复的版本记录', self.report())

        routes = self.routes()
        owned = [band for band in BANDS if routes[band] == pool]
        self.note('side_start', pool=pool, previous=current, target=wanted, owns=owned)
        self.runtime.prepare(pool, wanted)
        held = self.hold_old_lease(pool, owned)
        for band in owned:
            self.ensure_route(band, other(pool))
        if not owned:
            # A resumed run finds this side owning nothing: its bands already
            # moved to the other side in the interrupted run. Confirm the other
            # side still issues every band, since it carries the load while we
            # restart this container.
            self.note('bands_already_elsewhere', pool=pool, issuer=other(pool))
        proof = self.prove_issuing(owned or BANDS, other(pool))

        self.note('stopping', pool=pool, version=current, bands_on=other(pool))
        stopped_at = time.time_ns() // 1_000_000
        self.runtime.stop(pool)
        stop_ms = time.time_ns() // 1_000_000 - stopped_at
        self.note('stopped', pool=pool, stop_ms=stop_ms, serving=self.stamp(pool, .1)[1] == 200)
        delivery = self.deliver_while_stopped(held, pool)
        started = self.runtime.start(pool, wanted, self.health_seconds)
        stamp, status = self.stamp(pool, 5)
        healthy = started and status == 200 and stamp.get('version') == wanted and stamp.get('health') == 'ok'
        if not healthy:
            if self.checkpoint:
                self.checkpoint.attempt({'pool':pool, 'wanted':wanted,
                                         'observed':stamp.get('version'), 'ok':False})
                self.checkpoint.save()
            self.note('health_failed', pool=pool, wanted=wanted, observed=stamp)
            self.runtime.prepare(pool, current)
            if not self.runtime.start(pool, current, self.health_seconds):
                raise RolloutFault('rollback_failed',
                                   f'{pool} 的 {wanted!r} 未通过健康检查，回退 {current!r} 也失败',
                                   self.report() | {'delivery':delivery, 'issued_by_other_side':proof})
            if self.checkpoint:
                self.checkpoint.good(pool, current)
                self.checkpoint.save()
            self.note('rolled_back', pool=pool, version=current)
            raise RolloutFault(
                'health_failed',
                f'{pool} 的版本 {wanted!r} 未通过健康检查（观察到 {stamp.get("version")!r}）。'
                f'已回退到 {current!r} 并确认它可应答；另一侧 {other(pool)} 仍持有 '
                f'{",".join(owned)} 并已证明可发放。修正后重跑同一请求会从当前运行状态继续。',
                self.report() | {'delivery':delivery, 'issued_by_other_side':proof,
                                 'rolled_back_to':current, 'resume':True})
        if self.checkpoint:
            self.checkpoint.good(pool, wanted)
            self.checkpoint.done(pool, wanted)
            self.checkpoint.attempt({'pool':pool, 'wanted':wanted, 'observed':wanted, 'ok':True})
            self.checkpoint.save()
        self.note('side_done', pool=pool, version=wanted)
        self.trail[pool] = {'previous':current, 'version':wanted, 'skipped':False,
                            'bands_moved':owned, 'delivery':delivery, 'issue_proved':proof}
        return self.trail[pool]

    def recover_side(self, pool):
        """Bring a stopped side back with the last version seen healthy."""
        last_good = self.checkpoint.good(pool) if self.checkpoint else None
        if last_good and self.runtime.start(pool, last_good, self.health_seconds):
            self.note('recovered', pool=pool, version=last_good)
            return last_good
        raise RolloutFault('recover_failed', f'{pool} 停止且没有已知可恢复的版本',
                           self.report() | {'last_good':last_good})

    # -- finishing -------------------------------------------------------
    def restore_layout(self):
        moves = []
        for band, pool in self.plan['layout'].items():
            if self.routes()[band] != pool:
                self.note('layout_move', band=band, target=pool)
                self.ensure_route(band, pool)
                moves.append({'band':band, 'pool':pool})
        return moves

    def verify_layout(self):
        routes = self.desk.routes()
        wrong = {band: row['pool'] for band, row in routes.items()
                 if row['pool'] != self.plan['layout'][band]}
        if wrong:
            raise RolloutFault('layout_mismatch', f'条带线路与要求不符：{wrong}', self.report())
        checks = {}
        for band in BANDS:
            payload = self.ready_to_issue(band)
            if not payload['issuer_ready']:
                raise RolloutFault('layout_not_issuing', f'{band} 最终不能发放：{payload}',
                                   self.report())
            checks[band] = {'pool':routes[band]['pool'], 'epoch':routes[band]['epoch'],
                            'issuer_ready':payload['issuer_ready'],
                            'visible_through':payload['visible_through']}
        return checks

    def verify_versions(self):
        stamps = {}
        for pool in POOLS:
            stamp, status = self.stamp(pool, 5)
            wanted = target_for(self.plan, pool)
            if status != 200 or stamp.get('version') != wanted or stamp.get('health') != 'ok':
                raise RolloutFault('version_mismatch',
                                   f'{pool} 运行版本 {stamp.get("version")!r} 不是 {wanted!r}',
                                   self.report())
            stamps[pool] = {'version':stamp['version'], 'health':stamp['health'],
                            'role':stamp.get('role'), 'image':self.runtime.image_tag(pool)}
        return stamps

    def verify_mirrors(self, seconds=40):
        deadline = time.monotonic() + seconds
        last = None
        while time.monotonic() < deadline:
            status, proof, _ = self.desk.frozen_reconcile()
            last = proof
            if (status == 200 and proof.get('pools')
                    and all(side.get('matched') for side in proof['pools'])):
                self.note('mirrors_matched', fence=proof['fence'],
                          accepted=proof['accepted'], finished=proof['finished'])
                return {'fence':proof['fence'], 'digest':proof['digest'],
                        'accepted':proof['accepted'], 'finished':proof['finished'],
                        'pools':{side['pool']: {'volume':side['volume'], 'matched':side['matched']}
                                 for side in proof['pools']}}
            time.sleep(.1)
        raise RolloutFault('mirror_unsettled', f'两侧卷未在 {seconds} 秒内对齐：{last}',
                           self.report())

    # -- entry -----------------------------------------------------------
    def run(self):
        self.note('plan', **self.plan)
        start_routes = self.routes()
        start_versions = {pool: self.stamp(pool)[0].get('version') for pool in POOLS}
        self.note('start', routes=start_routes, versions=start_versions,
                  resumed=[pool for pool in POOLS if self.checkpoint and self.checkpoint.done(pool)])
        results = {}
        for pool in POOLS:
            results[pool] = self.roll_side(pool)
        self.note('sides_done', **{pool:self.stamp(pool)[0].get('version') for pool in POOLS})
        moves = self.restore_layout()
        layout = self.verify_layout()
        versions = self.verify_versions()
        mirrors = self.verify_mirrors()
        self.note('complete')
        return {'plan':self.plan, 'before':{'routes':start_routes, 'versions':start_versions},
                'sides':results, 'layout_moves':moves, 'routes':layout,
                'versions':versions, 'mirrors':mirrors,
                'two_versions_distinct': self.plan['reed_version'] != self.plan['mist_version'],
                'events':self.events}
