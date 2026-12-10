"""等待式领取验收：交接唤醒、到点/过期对照、候选落后、主动断开、首发时延。"""
import http.client
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

from current.config import DESK_URL
from current.transport import exchange

from .client import call, until
from .concurrent import percentile
from .crossings import activate, next_crossing, paired
from .tasks import claim, complete, expect_lease, intake


def wait_claim(band, wait_ms, lease_ms=3000):
    """一次等待式领取，记录单调时钟起止与到达墙钟。"""
    started = time.monotonic()
    payload, _ = call('claim', {'band': band, 'lease_ms': lease_ms, 'wait_ms': wait_ms})
    return {'payload': payload, 'started': started, 'elapsed': time.monotonic() - started,
            'arrived': time.time()}


def waiting_count(band):
    return call('state')[0].get('waiting', {}).get(band, 0)


def idle(band):
    assert claim(band) is None, f'条带 {band} 仍有可领取请求，无法开始验收'


def check_lease(item):
    """每个等待式领取都必须按最终实际发放线路发出，且不得提前领取未可见任务。"""
    lease = item['payload']['lease']
    route = item['payload']['route']
    assert lease['pool'] == route['pool'] and lease['epoch'] == route['epoch'], '发放线路与最终线路不符'
    assert item['payload']['visible_through'] >= lease['id'], '提前领取了未可见任务'
    return lease


def handover(run):
    """16 个等待者空条带等待，切出旧线路后只登记 4 条，核对到达后 400ms 内交给 4 位。"""
    band = 'shoal'
    idle(band)
    waits = [800 + 80 * index for index in range(16)]  # 各自最多 2 秒
    with ThreadPoolExecutor(max_workers=16) as members:
        futures = [members.submit(wait_claim, band, wait) for wait in waits]
        until(lambda: waiting_count(band) == 16)
        ticket = activate(next_crossing(band))
        ids = [intake(run, f'handover-{index}', band)[0]['id'] for index in range(4)]
        seen = {}
        def arrived():
            proof = call('reconcile')[0]
            head = next(side['head'] for side in proof['pools'] if side['pool'] == ticket['target'])
            if head >= ids[-1]:
                seen.setdefault('at', time.monotonic())
                return True
            return None
        until(arrived)
        results = [future.result() for future in futures]
    leased = [item for item in results if item['payload']['lease']]
    empty = [item for item in results if not item['payload']['lease']]
    assert len(leased) == 4 and len(empty) == 12, f'等待者分配数量不符: {len(leased)}/{len(empty)}'
    epoch = ticket['epoch'] + 1
    handed = [check_lease(item) for item in leased]
    for lease in handed:
        assert lease['pool'] == ticket['target'] and lease['epoch'] == epoch, '等待未以最终发放线路为准'
    assert {lease['id'] for lease in handed} == set(ids), '4 位等待者未各拿到不同请求'
    latency = [round((item['started'] + item['elapsed'] - seen['at']) * 1000, 1) for item in leased]
    assert max(latency) <= 400, f'核对到达后 400ms 内未交给等待者: {latency}'
    for item, wait in zip(results, waits):
        if item['payload']['lease']:
            continue
        assert item['payload']['route']['pool'] == ticket['target'], '空回未按最终线路为准'
        assert wait / 1000 - 0.15 <= item['elapsed'] <= wait / 1000 + 0.5, \
            f'空回未按各自等待时间: {item["elapsed"]:.3f}s vs {wait}ms'
    for lease in handed:
        complete(lease)
    return {'leases': sorted(lease['id'] for lease in handed), 'handover_ms': latency,
            'empty': len(empty), 'pool': ticket['target'], 'epoch': epoch, 'mirrors': paired()}


def time_based(run):
    """对照：不接收新请求，只由暂缓到点与租约过期带来可领取项。"""
    band = 'shelf'
    idle(band)
    deferred_id = intake(run, 'defer-source', band)[0]['id']
    expiring_id = intake(run, 'expiry-source', band)[0]['id']
    deferred = complete(expect_lease(band, deferred_id), 'defer', 900)
    due_at = (deferred['committed'] + 900) / 1000
    expiring = expect_lease(band, expiring_id, 600)
    expires_at = expiring['deadline'] / 1000
    with ThreadPoolExecutor(max_workers=2) as members:
        futures = [members.submit(wait_claim, band, 2000) for _ in range(2)]
        until(lambda: waiting_count(band) == 2)
        results = [future.result() for future in futures]  # 期间不登记任何新请求
    by_id = {}
    for item in results:
        if item['payload']['lease']:
            by_id[check_lease(item)['id']] = item
    assert set(by_id) == {deferred_id, expiring_id}, '到点与过期未带来预期的可领取项'
    for position, item in by_id.items():
        assert item['payload']['lease']['attempt'] == 2, '到点/过期后未重新发放'
        lower = due_at if position == deferred_id else expires_at
        assert lower - 0.1 <= item['arrived'] <= lower + 0.5, \
            f'#{position} 到达时刻越界: {item["arrived"]:.3f} 不在 [{lower - 0.1:.3f}, {lower + 0.5:.3f}]'
    for item in by_id.values():
        complete(item['payload']['lease'])
    return {'deferred': deferred_id, 'expired': expiring_id,
            'deferred_delay_ms': round((by_id[deferred_id]['arrived'] - due_at) * 1000, 1),
            'expired_delay_ms': round((by_id[expiring_id]['arrived'] - expires_at) * 1000, 1),
            'mirrors': paired()}


def activate_counting(ticket, counter):
    def attempt():
        status, payload = exchange(DESK_URL, f'/api/crossings/{ticket["id"]}/activate', {}, timeout=3)
        if status == 200:
            return payload
        if status == 409 and payload.get('code') == 'candidate_unverified':
            counter[0] += 1
            return None
        raise RuntimeError(f'交接确认失败: HTTP {status} {payload}')
    return until(attempt)


def lagging(run):
    """候选一时落后：等待式领取穿过未核对的交接窗口，不得提前领取未可见任务。"""
    band = 'shoal'
    idle(band)
    burst = [intake(run, f'lag-{index}', band)[0]['id'] for index in range(24)]
    ticket = next_crossing(band)
    counter = [0]
    drained = []
    guard = threading.Lock()
    deadline = time.monotonic() + 30

    def drain():
        while True:
            with guard:
                if len(drained) >= len(burst):
                    return
            if time.monotonic() > deadline:
                raise RuntimeError('候选落后期间领取停滞')
            item = wait_claim(band, 800)
            if item['payload']['lease'] is None:
                continue
            lease = check_lease(item)
            complete(lease)
            with guard:
                drained.append(lease['id'])

    with ThreadPoolExecutor(max_workers=5) as members:
        activating = members.submit(activate_counting, ticket, counter)
        workers = [members.submit(drain) for _ in range(4)]
        transfer = activating.result()
        for worker in workers:
            worker.result()
    assert sorted(drained) == burst, '候选落后期间领取丢失或重复'
    epoch = ticket['epoch'] + 1
    with ThreadPoolExecutor(max_workers=2) as members:
        futures = [members.submit(wait_claim, band, 2000) for _ in range(2)]
        until(lambda: waiting_count(band) == 2)
        post = [intake(run, f'lag-post-{index}', band)[0]['id'] for index in range(2)]
        results = [future.result() for future in futures]
    leases = [check_lease(item) for item in results]
    assert {lease['id'] for lease in leases} == set(post), '切换后登记未送达等待者'
    for lease in leases:
        assert lease['pool'] == ticket['target'] and lease['epoch'] == epoch, '等待未以最终发放线路为准'
        complete(lease)
    return {'unverified_retries': counter[0], 'drained': len(drained), 'transfer': transfer['id'],
            'post_pool': ticket['target'], 'epoch': epoch, 'mirrors': paired()}


def disconnected(run):
    """客户主动断开：等待即刻作废，可领取项不得虚耗在断开的客户上。"""
    band = 'shelf'
    idle(band)
    desk = urlsplit(DESK_URL)
    connection = http.client.HTTPConnection(desk.hostname, desk.port, timeout=5)
    connection.request('POST', '/api/claim',
                       json.dumps({'band': band, 'lease_ms': 3000, 'wait_ms': 2000}),
                       {'Content-Type': 'application/json'})
    until(lambda: waiting_count(band) == 1)
    connection.close()
    until(lambda: waiting_count(band) == 0)
    with ThreadPoolExecutor(max_workers=1) as members:
        future = members.submit(wait_claim, band, 2000)
        until(lambda: waiting_count(band) == 1)
        job_id = intake(run, 'disconnect-target', band)[0]['id']
        item = future.result()
    lease = check_lease(item)
    assert lease['id'] == job_id and lease['attempt'] == 1, '断开的客户虚耗了处理额度'
    complete(lease)
    return {'job': job_id, 'attempt': lease['attempt'], 'mirrors': paired()}


def intake_latency(run):
    """等待负载下四路首发：登记入口 P95 保持在 250ms 以内。"""
    band = 'silt'
    idle(band)
    lanes, each = 4, 24
    latencies = []
    drained = []
    guard = threading.Lock()
    deadline = time.monotonic() + 30

    def write(lane):
        for index in range(each):
            _, latency = intake(run, f'lane{lane}-{index}', band)
            with guard:
                latencies.append(latency)
            time.sleep(.02)

    def consume():
        while True:
            with guard:
                if len(drained) >= lanes * each:
                    return
            if time.monotonic() > deadline:
                raise RuntimeError('等待式消费停滞')
            item = wait_claim(band, 800)
            if item['payload']['lease'] is None:
                continue
            complete(check_lease(item))
            with guard:
                drained.append(item['payload']['lease']['id'])

    with ThreadPoolExecutor(max_workers=12) as members:
        writers = [members.submit(write, lane) for lane in range(lanes)]
        consumers = [members.submit(consume) for _ in range(8)]
        for future in writers + consumers:
            future.result()
    assert len(drained) == lanes * each and len(set(drained)) == lanes * each, '等待式消费丢失或重复'
    p95 = percentile(latencies, .95)
    assert p95 <= 250, f'四路首发 P95 超限: {p95}ms'
    return {'first_sends': len(latencies), 'p95_ms': p95, 'drained': len(drained), 'mirrors': paired()}


def suite(run):
    return {
        'handover': handover(run),
        'time_based': time_based(run),
        'lagging': lagging(run),
        'disconnected': disconnected(run),
        'intake_latency': intake_latency(run),
    }
