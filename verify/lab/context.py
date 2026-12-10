"""Scenario execution context: recorded calls + quiet waits + domain helpers."""
import time

from .trace import Recorder, redact


def project_obs(path, payload):
    """Canonical, randomness-free observation for cross-side trace comparison."""
    if not isinstance(payload, dict):
        return redact(payload)
    if path.startswith('api/intake') or path == '/api/intake':
        return {'id': payload.get('id'), 'replay': payload.get('replay')}
    if path.startswith('api/claim') or path == '/api/claim':
        lease = payload.get('lease')
        return {
            'lease': None if not lease else {
                'id': lease.get('id'), 'attempt': lease.get('attempt'),
                'pool': lease.get('pool'), 'epoch': lease.get('epoch'),
            },
            'route': (None if not payload.get('route') else
                      {'pool': payload['route'].get('pool'), 'epoch': payload['route'].get('epoch')}),
            'visible_through': payload.get('visible_through'),
        }
    if path.startswith('api/settle') or path == '/api/settle':
        return {k: payload.get(k) for k in ('id', 'outcome', 'event', 'pool', 'epoch', 'replay')}
    m = __import__('re').fullmatch(r'api/job/(\d+)', path.lstrip('/'))
    if m or path.startswith('/api/job/') or path.startswith('api/job/'):
        job = payload.get('job', {})
        return {
            'job': {k: job.get(k) for k in ('seq', 'sender', 'key', 'band', 'item', 'state', 'attempt', 'ready_at')},
            'claimable': payload.get('claimable'), 'lease_live': payload.get('lease_live'),
            'attempts': [{'attempt': a.get('attempt'), 'pool': a.get('pool'), 'epoch': a.get('epoch'),
                          'outcome': a.get('outcome'), 'delay': a.get('delay'), 'event': a.get('event'),
                          'committed': a.get('committed'), 'issued': a.get('issued'), 'deadline': a.get('deadline')}
                         for a in payload.get('attempts', [])],
        }
    if path.startswith('api/crossings'):
        return {k: payload.get(k) for k in ('id', 'band', 'origin', 'target', 'epoch', 'fence',
                                            'digest', 'activated', 'volume')}
    if path.startswith('api/state'):
        return {'routes': [{'band': r.get('band'), 'pool': r.get('pool'), 'epoch': r.get('epoch')}
                           for r in payload.get('routes', [])],
                'head': payload.get('head'),
                'counts': sorted((c.get('band'), c.get('state'), c.get('total'))
                                 for c in payload.get('counts', [])),
                'transfers': [{'id': t.get('id'), 'band': t.get('band'), 'origin': t.get('origin'),
                               'target': t.get('target'), 'epoch': t.get('epoch'), 'fence': t.get('fence'),
                               'digest': t.get('digest'), 'activated': t.get('activated'),
                               'volume': t.get('volume')} for t in payload.get('transfers', [])]}
    if path.startswith('api/reconcile'):
        return {'fence': payload.get('fence'), 'accepted': payload.get('accepted'),
                'finished': payload.get('finished'),
                'pools': sorted((p.get('pool'), p.get('status'), p.get('head'), p.get('matched'))
                                for p in payload.get('pools', []))}
    if path.lstrip('/').startswith('journal'):
        return {'entries': [{'seq': e.get('seq'), 'event': e.get('event')}
                            for e in payload.get('entries', [])]}
    return redact(payload)


class Ctx:
    def __init__(self, group, side, client, stack):
        self.group = group
        self.side = side
        self.client = client
        self.stack = stack
        self.rec = Recorder(side, group)

    # ---- low level -------------------------------------------------------
    def call(self, name, path, body=None, method='POST', expect=None, expect_code=None,
             timeout=5.0, record=True, volatile=False):
        result = self.client.call(path, body, method=method, timeout=timeout)
        if record:
            obs = project_obs(path, result.payload)
            self.rec.add_step(name, result, {'method': method, 'path': path, 'body': body},
                              obs=obs, volatile=volatile)
        if expect is not None:
            self.rec.check(result.status == expect, name + ':http',
                           f'want {expect} got {result.status} {result.payload}')
        if expect_code is not None:
            self.rec.check(result.code() == expect_code, name + ':code',
                           f'want {expect_code} got {result.code()} {result.payload}')
        return result

    def q(self, path, body=None, method='POST', timeout=5.0):
        """Quiet call: no trace step (used by polling/waiting)."""
        return self.client.call(path, body, method=method, timeout=timeout)

    def check(self, condition, name, detail=''):
        return self.rec.check(condition, f'{self.group}/{self.side}:{name}', detail)

    def wait_until(self, predicate, timeout=8.0, interval=0.02, desc='condition'):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                last = predicate()
            except Exception as error:  # noqa: BLE001 - polling must survive transient errors
                last = None
                self.last_wait_error = repr(error)
            if last:
                return last
            time.sleep(interval)
        raise RuntimeError(f'[{self.group}/{self.side}] 等待超时: {desc}; last={last!r}')

    def sleep(self, seconds):
        time.sleep(seconds)

    # ---- domain helpers (quiet unless noted) -----------------------------
    def intake(self, key, band='silt', item=None, sender=None, record=False, name='intake'):
        # 发送者/键在两侧必须逐字一致（各自独立的空库），故不含 side 标记。
        body = {'sender': sender or f'{self.group}-ops', 'key': key,
                'band': band, 'item': item or f'index-{key}'}
        if record:
            return self.call(name, 'api/intake', body)
        return self.q('api/intake', body)

    def claim_any(self, band='silt', lease_ms=3000, record=False, name='claim'):
        body = {'band': band, 'lease_ms': lease_ms}
        if record:
            return self.call(name, 'api/claim', body)
        return self.q('api/claim', body)

    def claim_for(self, job_id, band='silt', lease_ms=3000, timeout=9.0):
        """Poll claims until the lease for ``job_id`` is issued (replication safe)."""
        def find():
            result = self.q('api/claim', {'band': band, 'lease_ms': lease_ms})
            lease = result.payload.get('lease') if result.status == 200 else None
            if lease and lease['id'] == job_id:
                return lease
            if lease:
                # Unexpected stray lease in an isolated group: close it so the
                # target remains the only outstanding work (should not happen
                # on fresh per-group stacks).
                self.q('api/settle', {'token': lease['token'], 'outcome': 'done', 'delay_ms': 0})
            return None
        return self.wait_until(find, timeout=timeout, interval=0.02, desc=f'claim job {job_id}')

    def settle(self, token, outcome='done', delay=0, record=False, name='settle'):
        body = {'token': token, 'outcome': outcome, 'delay_ms': delay}
        if record:
            return self.call(name, 'api/settle', body)
        return self.q('api/settle', body)

    def job(self, job_id, record=False, name='job-detail'):
        if record:
            return self.call(name, f'api/job/{job_id}', method='GET')
        return self.q(f'api/job/{job_id}', method='GET')

    def state(self):
        return self.q('api/state', method='GET')

    def reconcile(self):
        return self.q('api/reconcile', method='GET', timeout=8.0)

    def journal(self, after=0, limit=128):
        # 日志分页入口是 /journal（镜像复制也用它），不在 /api 前缀下。
        return self.q(f'journal?after={after}&limit={limit}', method='GET')

    def wait_mirrors(self, timeout=12.0):
        def matched():
            proof = self.reconcile()
            if proof.status != 200:
                return None
            payload = proof.payload
            if all(p.get('matched') for p in payload.get('pools', [])):
                return payload
            return None
        return self.wait_until(matched, timeout=timeout, interval=0.05, desc='mirrors matched')

    def current_route(self, band):
        state = self.state().payload
        return next(r for r in state['routes'] if r['band'] == band)

    def make_crossing(self, band, target=None, record=False, name='crossing'):
        if target is None:
            current = self.current_route(band)['pool']
            target = 'mist' if current == 'reed' else 'reed'
        body = {'band': band, 'target': target}
        if record:
            return self.call(name, 'api/crossings', body)
        return self.q('api/crossings', body)

    def activate_once(self, transfer_id, record=False, name='activate'):
        path = f'api/crossings/{transfer_id}/activate'
        if record:
            return self.call(name, path, {}, method='POST')
        return self.q(path, {})

    def wait_activate(self, transfer_id, timeout=12.0):
        """Poll activation until 200; candidate_unverified is the expected wait."""
        def go():
            result = self.activate_once(transfer_id)
            if result.status == 200:
                return result.payload
            if result.code() == 'candidate_unverified':
                return None
            # stale_transfer etc. are definitive: surface to the scenario.
            raise RuntimeError(f'activate {transfer_id} unexpected {result.status} {result.payload}')
        return self.wait_until(go, timeout=timeout, interval=0.05, desc=f'activate {transfer_id}')
