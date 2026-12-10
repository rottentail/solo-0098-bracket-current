"""四路持续登记演练（r007 生命周期收拢后的验收负载）。

四条登记路径（4 个写线程）在 ``silt`` 上持续提交新请求并立即重投校验，
两个处理线程持续领取并登记结果；与此同时把本次对照覆盖的跨线/生命周期案例
作为检查点织入同一次持续流量：

* silt 旧线长租约锚点：四路写入期间完成 reed→mist 切换，切换后旧凭据仍按
  签发线路/代次确认（旧线切换后提交），新流量在切换后由消费者以新代次发放；
* shoal 独立带：正向切换 + 并行申请 stale + 新线发放 + 旧线结果与同稿重投/
  冲突 + 反向移交；
* shelf 独立带：截止前后、旧尝试超期、第二次尝试已发放、暂缓到点重领。

验收口径：四路“首发登记”HTTP 延迟的 P95 <= ``p95_limit``（默认 250ms），
所有键恰好一条持久请求、结果恰好登记一次，双边卷最终一致。

可在 Compose 内运行：``python -m drill.run --workflow fourway``；
也可由 ``verify/qa.py drill`` 在无 Docker 的本机 loopback 栈上运行。
"""
import math
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from .client import call, until
from .crossings import activate, next_crossing, paired
from .tasks import claim, complete, expect_lease, intake

P95_LIMIT_MS = 250.0


def percentile(samples, rank):
    if not samples:
        return 0.0
    ordered = sorted(samples)
    return round(ordered[math.ceil(rank * len(ordered)) - 1], 2)


def _job(job_id):
    return call(f'job/{job_id}')[0]


def _shelf_deadline_checkpoint(run):
    """截止前后 + 超期 + 第二次尝试已发放 + 重领（shelf，无消费者竞争）。"""
    jid = intake(run, 'fw-deadline', 'shelf')[0]['id']
    old = expect_lease('shelf', jid, 120)
    until(lambda: not _job(jid)['lease_live'], seconds=6)
    elapsed = call('settle', {'token': old['token'], 'outcome': 'done', 'delay_ms': 0}, status=409)[0]
    assert elapsed['code'] == 'lease_elapsed', elapsed
    second = expect_lease('shelf', jid, 5000)
    assert second['attempt'] == 2 and second['token'] != old['token'], second
    closed = complete(second, 'failed')
    old_after = call('settle', {'token': old['token'], 'outcome': 'done', 'delay_ms': 0}, status=409)[0]
    assert old_after['code'] == 'lease_elapsed', old_after
    replay = complete(second, 'failed')
    conflict = call('settle', {'token': second['token'], 'outcome': 'done', 'delay_ms': 0}, status=409)[0]
    assert conflict['code'] == 'outcome_conflict', conflict
    job = _job(jid)
    assert [a['outcome'] for a in job['attempts']] == [None, 'failed'], job['attempts']
    return {'job': jid, 'old_rejected': elapsed['code'], 'second_event': closed['event'],
            'replay_event': replay['event'], 'conflict': conflict['code']}


def _shelf_defer_checkpoint(run):
    """暂缓窗口内不可领、到点后以新尝试重领并完成。"""
    jid = intake(run, 'fw-defer', 'shelf')[0]['id']
    lease = expect_lease('shelf', jid, 3000)
    deferred = complete(lease, 'defer', 180)
    assert deferred['event'] is None, deferred
    hidden = claim('shelf')
    assert hidden is None, f'暂缓窗口内出现可领取: {hidden}'
    until(lambda: _job(jid)['claimable'], seconds=6)
    redriven = expect_lease('shelf', jid, 3000)
    assert redriven['attempt'] == 2, redriven
    done = complete(redriven, 'done')
    job = _job(jid)
    assert [a['outcome'] for a in job['attempts']] == ['defer', 'done'], job['attempts']
    return {'job': jid, 'delay_hidden': True, 'redrive_attempt': redriven['attempt'], 'event': done['event']}


def _shoal_cross_line_checkpoint(run):
    """跨线全套：正向、竞争申请、新线发放、旧线提交/重投/冲突、反向。"""
    old_id = intake(run, 'fw-shoal-old', 'shoal')[0]['id']
    old = expect_lease('shoal', old_id, 14000)
    first = next_crossing('shoal')
    competing = next_crossing('shoal')
    forward = activate(first)
    stale = call(f'crossings/{competing["id"]}/activate', {}, status=409)[0]
    assert stale['code'] == 'stale_transfer', stale

    new_id = intake(run, 'fw-shoal-new', 'shoal')[0]['id']
    new = expect_lease('shoal', new_id, 4000)
    new_result = complete(new, 'done')

    old_result = complete(old, 'done')
    old_replay = complete(old, 'done')
    old_conflict = call('settle', {'token': old['token'], 'outcome': 'failed', 'delay_ms': 0}, status=409)[0]

    back_ticket = next_crossing('shoal')
    back = activate(back_ticket)
    assert (old['pool'], new['pool']) == (first['origin'], first['target'])
    assert new['epoch'] == old['epoch'] + 1 == first['epoch'] + 1
    assert old_result['pool'] == old['pool'] and old_result['epoch'] == old['epoch']
    assert old_replay['replay'] is True and old_replay['event'] == old_result['event']
    assert old_conflict['code'] == 'outcome_conflict'
    # activate 返回的是交接记录（target/origin/volume），线路归属以申请方向为准。
    assert back['origin'] == first['target'] and back['target'] == first['origin'], back
    assert back['epoch'] == first['epoch'] + 1 and back['activated'] is not None, back
    return {'forward': {'id': forward['id'], 'origin': forward['origin'], 'target': forward['target'],
                        'epoch': forward['epoch']},
            'stale': stale['code'],
            'new_result': {'pool': new_result['pool'], 'epoch': new_result['epoch'], 'event': new_result['event']},
            'old_result': {'pool': old_result['pool'], 'epoch': old_result['epoch'],
                           'event': old_result['event'], 'replay_event': old_replay['event']},
            'old_conflict': old_conflict['code'],
            'reverse': {'id': back['id'], 'origin': back['origin'], 'target': back['target'],
                        'epoch': back['epoch'], 'volume': back['volume']}}


def run_four_way(run, writers=4, per_writer=24, interval=0.02, p95_limit=P95_LIMIT_MS):
    band = 'silt'
    # 切换前先持有一条 14s 旧线锚点租约：消费者只领“当前可领”任务，不会动它。
    anchor_id = intake(run, 'fw-silt-old-anchor', band)[0]['id']
    anchor = expect_lease(band, anchor_id, 14000)

    started = Event()
    writers_done = Event()
    latencies = []
    write_rows = []
    write_errors = []

    def write_stream(writer):
        rows = []
        for index in range(per_writer):
            key = f'w{writer}-{index}'
            try:
                receipt, latency = intake(run, key, band)
                duplicate, _ = intake(run, key, band)
                assert not receipt['replay'], receipt
                assert duplicate == {'id': receipt['id'], 'replay': True}, duplicate
                rows.append({'path': writer, 'key': key, 'id': receipt['id'], 'latency_ms': latency})
                latencies.append(latency)
                write_rows.append(rows[-1])
                started.set()
                time.sleep(interval)
            except Exception as error:  # noqa: BLE001 - 收集后在主线程统一失败
                write_errors.append({'writer': writer, 'index': index, 'error': repr(error)})
                raise
        return rows

    def consume():
        outcomes = []
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            lease = claim(band)
            if lease:
                outcomes.append(complete(lease))
            elif writers_done.is_set():
                return outcomes
            else:
                time.sleep(0.012)
        raise RuntimeError('四路演练消费者超时未排空')

    checkpoints = {}

    def orchestrate():
        if not started.wait(5):
            raise RuntimeError('四路登记未启动')
        time.sleep(0.25)  # 让四路流量进入持续状态
        # 跨线主案例：silt 在持续写入中切换，旧锚点切换后提交。
        ticket = next_crossing(band)
        transfer = activate(ticket)
        old_after = complete(anchor, 'done')
        assert old_after['pool'] == ticket['origin'] and old_after['epoch'] == ticket['epoch'], old_after
        checkpoints['silt_cross'] = {'ticket': {'origin': ticket['origin'], 'target': ticket['target'],
                                                 'epoch': ticket['epoch'], 'fence': ticket['fence']},
                                      'activated_volume': transfer['volume'],
                                      'old_anchor_result': {'id': old_after['id'], 'pool': old_after['pool'],
                                                            'epoch': old_after['epoch'], 'event': old_after['event']}}
        # 其他条带的跨线与生命周期检查点与四路流量并发执行。
        checkpoints['shoal_cross_line'] = _shoal_cross_line_checkpoint(run)
        checkpoints['shelf_deadline'] = _shelf_deadline_checkpoint(run)
        checkpoints['shelf_defer'] = _shelf_defer_checkpoint(run)
        return checkpoints

    with ThreadPoolExecutor(max_workers=writers + 3) as members:
        write_futures = [members.submit(write_stream, w) for w in range(writers)]
        consume_futures = [members.submit(consume) for _ in range(2)]
        orch_future = members.submit(orchestrate)
        all_rows = [row for future in write_futures for row in future.result()]
        checkpoints = orch_future.result(timeout=90)
        writers_done.set()
        outcomes = [row for future in consume_futures for row in future.result()]

    if write_errors:
        raise RuntimeError(f'写路径错误: {write_errors[:3]}')
    identifiers = {row['id'] for row in all_rows}
    assert len(all_rows) == writers * per_writer, (len(all_rows), writers * per_writer)
    assert len(identifiers) == len(all_rows), '四路键产生了重复接收号'

    # 消费者可能因卷复制延迟在“当前无可见任务”时提前结束；按持久进度做确定性
    # 排空兜底，保证四路首发的每一个请求都有唯一结果登记。
    covered = {row['id'] for row in outcomes}
    missing = identifiers - covered
    drain_deadline = time.monotonic() + 30
    while missing and time.monotonic() < drain_deadline:
        lease = claim(band)
        if lease:
            outcomes.append(complete(lease))
            covered.add(lease['id'])
            missing.discard(lease['id'])
        else:
            time.sleep(0.05)
    outcome_ids = {row['id'] for row in outcomes}
    assert identifiers == outcome_ids, f'四路请求未全部登记结果: missing={sorted(identifiers - outcome_ids)[:8]}'

    p95 = percentile(latencies, 0.95)
    p50 = percentile(latencies, 0.50)
    maximum = round(max(latencies), 2) if latencies else 0.0
    assert p95 <= p95_limit, f'首发 P95 {p95}ms 超过阈值 {p95_limit}ms'

    mirrors = paired()
    assert all(side['matched'] for side in mirrors['pools']), mirrors
    pool_counts = {p: sum(o['pool'] == p for o in outcomes) for p in ('reed', 'mist')}
    # 切换后流量必须由新线发放；旧线证据由切换前消费者结果与旧锚点回执共同给出。
    assert pool_counts['mist'] > 0, f'切换后没有 mist 发放结果: {pool_counts}'
    anchor_pool = checkpoints['silt_cross']['old_anchor_result']['pool']
    assert pool_counts['reed'] > 0 or anchor_pool == 'reed', \
        f'缺少旧线 reed 证据: consumer={pool_counts}, anchor={anchor_pool}'

    return {
        'run': run,
        'paths': writers,
        'first_registrations': len(all_rows),
        'duplicate_replays': len(all_rows),
        'consumed_outcomes': len(outcomes),
        'p95_ms': p95,
        'p50_ms': p50,
        'max_ms': maximum,
        'p95_limit_ms': p95_limit,
        'p95_pass': p95 <= p95_limit,
        'latency_samples': len(latencies),
        'silt_outcome_pools': pool_counts,
        'silt_old_anchor_pool': anchor_pool,
        'checkpoints': checkpoints,
        'mirrors': mirrors,
    }
