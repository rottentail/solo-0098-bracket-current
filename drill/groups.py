import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Thread

from current.config import POOLS
from .client import call, until
from .concurrent import percentile
from .crossings import activate as activate_crossing, next_crossing, paired
from .tasks import claim, complete, expect_lease, intake


def open_group(bands, target):
    payload, elapsed = call('groups', {'bands':list(bands), 'target':target})
    assert not payload['replay']
    return payload, elapsed


def activate_group(ticket):
    def attempt():
        status, payload = call(f'groups/{ticket["id"]}/activate', {}, status=None)
        if status == 200:
            return payload
        if status != 409 or payload.get('code') != 'candidate_unverified':
            raise RuntimeError(f'成组生效失败: HTTP {status} {payload}')
        return None
    return until(attempt)


def resend(ticket):
    bands = [row['band'] for row in ticket['bands']]
    repeat, _ = call('groups', {'bands':bands, 'target':ticket['target']})
    again = call(f'groups/{ticket["id"]}/activate', {})[0]
    assert repeat['id'] == ticket['id'] and repeat['replay'], '原申请重发未取回同一组回执'
    assert again['id'] == ticket['id'] and again['replay'] and again['activated'] == ticket['activated']
    return repeat


def settle_twice(lease):
    first = complete(lease)
    repeated = complete(lease)
    assert repeated['replay'] and repeated['event'] == first['event']
    assert (first['pool'], first['epoch']) == (lease['pool'], lease['epoch']), '旧线结果被错记为其他线路'
    return first


def align(bands):
    """把各条带先收到同一线路，返回该线路，便于整组只有一个候选。"""
    for _ in range(len(bands)):
        pools = [route['pool'] for route in call('state')[0]['routes'] if route['band'] in bands]
        if len(set(pools)) == 1:
            return pools[0]
        minority = [band for band in bands if
                    [route['pool'] for route in call('state')[0]['routes'] if route['band'] == band][0]
                    != max(set(pools), key=pools.count)]
        activate_crossing(next_crossing(minority[0]))
    raise RuntimeError('条带未统一到同一线路')


def opposite(pool):
    other = [candidate for candidate in POOLS if candidate != pool]
    assert other
    return other[0]


class Traffic:
    """四路首发、两路领取；首发前先挂住每带一个旧线在途租约。"""

    def __init__(self, run, bands, count, interval):
        self.run = run
        self.bands = bands
        self.count = count
        self.interval = interval
        self.done = Event()
        self.started = Event()
        self.members = ThreadPoolExecutor(max_workers=6)

    def __enter__(self):
        writes = [self.members.submit(self.write, index) for index in range(4)]
        consumers = [self.members.submit(self.consume, index) for index in range(2)]
        self.writes = writes
        self.consumers = consumers
        if not self.started.wait(5):
            raise RuntimeError('未收到负载启动信号')
        return self

    def write(self, index):
        rows = []
        for step in range(self.count // 4):
            band = self.bands[(index + step) % len(self.bands)]
            key = f'g{index}-{step}'
            sent = time.time_ns() // 1_000_000
            receipt, latency = intake(self.run, key, band)
            arrived = time.time_ns() // 1_000_000
            duplicate, _ = intake(self.run, key, band)
            assert not receipt['replay'] and duplicate == {'id':receipt['id'], 'replay':True}
            rows.append((receipt['id'], sent, arrived, latency, band))
            self.started.set()
            time.sleep(self.interval)
        return rows

    def consume(self, index):
        outcomes = []
        deadline = time.monotonic() + 25
        idle = 0
        turns = 0
        while time.monotonic() < deadline:
            band = self.bands[(index + turns) % len(self.bands)]
            turns += 1
            lease = claim(band)
            if lease:
                outcomes.append(complete(lease))
                idle = 0
            elif self.done.is_set():
                idle += 1
                if idle >= 2 * len(self.bands):
                    return outcomes
                time.sleep(.010)
            else:
                time.sleep(.012)
        raise RuntimeError('处理负载未在时限内结束')

    def finish(self):
        self.done.set()
        rows = [row for future in self.writes for row in future.result()]
        outcomes = [row for future in self.consumers for row in future.result()]
        return rows, outcomes

    def __exit__(self, *_):
        self.done.set()
        self.members.shutdown(wait=False, cancel_futures=True)


class Sampler:
    """持续读取各条带归属，用于判定路由快照是否全旧或全新。"""

    def __init__(self, bands):
        self.bands = set(bands)
        self.samples = []
        self.stop = Event()
        self.thread = Thread(target=self.sample, name='route-sampler', daemon=True)
        self.errors = []

    def sample(self):
        while not self.stop.is_set():
            try:
                routes = call('state')[0]['routes']
            except RuntimeError as error:
                self.errors.append(str(error))
                time.sleep(.01)
                continue
            self.samples.append({route['band']:route['pool'] for route in routes if route['band'] in self.bands})
            time.sleep(.004)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        time.sleep(.03)
        self.stop.set()
        self.thread.join()
        if not self.samples and self.errors:
            raise RuntimeError(f'路由快照未取到: {self.errors[0]}')


def uniform(sample, ticket):
    origins = {row['band']:row['origin'] for row in ticket['bands']}
    expected = set(origins)
    assert expected <= set(sample), '路由快照缺少本组条带'
    old = all(sample[band] == origins[band] for band in expected)
    new = all(sample[band] == ticket['target'] for band in expected)
    return old or new


def anchors_for(run, bands, duration=14_000):
    result = {}
    for band in bands:
        receipt = intake(run, f'anchor-{band}', band)[0]
        result[band] = expect_lease(band, receipt['id'], duration)
    return result


def normal(run, count=128, interval=.006):
    bands = ('silt', 'shoal')
    shared = align(bands)
    target = opposite(shared)
    anchors = anchors_for(run, bands)
    with Traffic(run, bands, count, interval) as flow:
        angle = Sampler(bands)
        time.sleep(.03)
        with angle:
            ticket, _ = open_group(bands, target)
            activated = activate_group(ticket)
            landed = [settle_twice(anchors[band]) for band in bands]
        rows, outcomes = flow.finish()
    assert activated['phase'] == 'new' and activated['activated'] and activated['volume']
    assert all(row['landed'] for row in activated['bands'])
    for row, result in zip(activated['bands'], landed):
        assert result['epoch'] == row['epoch'] and result['pool'] == row['origin']
    again = resend(activated)
    assert again['id'] == activated['id']
    identifiers = {row[0] for row in rows}
    assert len(identifiers) == len(rows) == len(outcomes) == count, '首发或完成数量不一致'
    assert identifiers == {row['id'] for row in outcomes}, '完成结果与首发接收号不闭合'
    assert all(uniform(sample, ticket) for sample in angle.samples), '路由快照出现新旧混合'
    phases = {frozenset(sample.values()) for sample in angle.samples}
    assert len(phases) == 2 and frozenset({target}) in phases, '路由快照未覆盖交接前后'
    p95 = percentile([row[3] for row in rows], .95)
    assert p95 <= 250, f'首发 P95 {p95} ms 超过 250 ms'
    return {'run':run, 'bands':list(bands), 'target':target, 'first_writes':len(rows),
            'first_errors':0, 'replays':len(rows), 'completed_once':len(outcomes),
            'p95_ms':p95, 'route_snapshots':len(angle.samples),
            'snapshot_pools':[sorted(phase) for phase in sorted(phases, key=sorted)],
            'group':activated, 'resend':{'id':again['id'],'replay':again['replay']},
            'old_in_flight':[{'band':band,'epoch':lease['epoch'],'pool':lease['pool']}
                             for band, lease in anchors.items()],
            'old_results':landed, 'mirrors':paired()}


def contention(run, count=128, interval=.006):
    bands = ('silt', 'shoal', 'shelf')
    shared = align(bands)
    target = opposite(shared)
    anchors = anchors_for(run, bands)
    with Traffic(run, bands, count, interval) as flow:
        ticket, _ = open_group(bands, target)
        moved = ticket['bands'][0]['band']
        untouched = [row['band'] for row in ticket['bands'] if row['band'] != moved]
        before = {route['band']:(route['pool'], route['epoch'])
                  for route in call('state')[0]['routes'] if route['band'] in untouched}
        crossing = activate_crossing(next_crossing(moved))
        after = {route['band']:(route['pool'], route['epoch'])
                 for route in call('state')[0]['routes'] if route['band'] in untouched}
        assert after == before, '未受影响的条带被改动'
        status, failure = call(f'groups/{ticket["id"]}/activate', {}, status=None)
        assert status == 409 and failure['code'] == 'group_stale', f'原申请未按受影响的条带拒绝: {failure}'
        assert failure['bands'] == [moved] and set(failure['unaffected']) == set(untouched)
        snapshot = call(f'groups/{ticket["id"]}')[0]
        assert snapshot['activated'] is None and not any(row['landed'] for row in snapshot['bands'])
        landed = [settle_twice(anchors[band]) for band in bands]
        rows, outcomes = flow.finish()
    moved_result = landed[bands.index(moved)]
    assert moved_result['pool'] == ticket['bands'][0]['origin'] and moved_result['epoch'] == ticket['bands'][0]['epoch']
    identifiers = {row[0] for row in rows}
    assert len(identifiers) == len(rows) == len(outcomes) == count, '首发或完成数量不一致'
    assert identifiers == {row['id'] for row in outcomes}, '完成结果与首发接收号不闭合'
    p95 = percentile([row[3] for row in rows], .95)
    assert p95 <= 250, f'首发 P95 {p95} ms 超过 250 ms'
    return {'run':run, 'bands':list(bands), 'target':target, 'first_writes':len(rows),
            'first_errors':0, 'replays':len(rows), 'completed_once':len(outcomes),
            'p95_ms':p95, 'moved':moved, 'crossing':crossing,
            'failure':failure, 'untouched_unchanged':{band:list(state) for band, state in after.items()},
            'snapshot':snapshot,
            'old_in_flight':[{'band':band,'epoch':lease['epoch'],'pool':lease['pool']}
                             for band, lease in anchors.items()],
            'old_results':landed, 'mirrors':paired()}
