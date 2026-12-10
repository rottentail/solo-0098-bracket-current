"""Bracket 依赖演练：共享前置 + 两个子请求（其一还有独立前置）+ 失败阻塞分支。

因果链与验收点：
1. 登记时可引用同一发布者已收回执的多个前置；子请求照常拿到接收回执。
2. 同接收号同前置列表重投返回原回执；改变（或清空）前置列表明确 409 冲突。
3. 共享前置持有旧线租约，切流后才用旧凭据登记结果；新线同时处理无依赖请求。
4. 某个前置终止失败后，子请求的阻塞原因可在 GET /api/job/{id} 查明，
   另一前置再成功也不能放行。
5. 最后一个前置结果进入新线可核对前缀后，持续领取客户端在 500ms 内
   拿到依赖已满足的子请求。
"""
import threading
import time

from current.config import POOL_URLS
from current.transport import exchange

from .client import call, until
from .crossings import activate, next_crossing, paired
from .tasks import complete, expect_lease, intake

BAND = 'silt'
CLAIM_SLA_MS = 500
POLL_INTERVAL = 0.003


def job_detail(job_id):
    return call(f'job/{job_id}')[0]


def claim_once(band, duration=4000):
    return call('claim', {'band': band, 'lease_ms': duration})[0]


def prefix_head(pool):
    """直接问线路卷的可核对前缀；内网不可达时退回 /api/reconcile。"""
    try:
        status, proof = exchange(POOL_URLS[pool], '/witness', timeout=2)
        if status == 200 and proof.get('pool') == pool and proof.get('status') == 'ready':
            return proof['head']
    except OSError:
        pass
    proof = call('reconcile')[0]
    match = next((side for side in proof['pools'] if side['pool'] == pool), None)
    return match['head'] if match else None


def bracket(run):
    band = BAND
    evidence = {'run': run, 'band': band, 'sla_ms': CLAIM_SLA_MS}

    # ---- 拓扑登记：所有前置先拿到回执，子请求再引用它们 -----------------
    p_id = intake(run, 'bracket-shared-p', band)[0]['id']
    i_id = intake(run, 'bracket-independent-i', band)[0]['id']
    f_id = intake(run, 'bracket-fail-f', band)[0]['id']
    g_id = intake(run, 'bracket-ok-g', band)[0]['id']
    s1_id = intake(run, 'bracket-sub-s1', band, depends_on=[p_id])[0]['id']
    s2_id = intake(run, 'bracket-sub-s2', band, depends_on=[p_id, i_id])[0]['id']
    b_id = intake(run, 'bracket-blocked-b', band, depends_on=[f_id, g_id])[0]['id']
    peer_id = intake(run + '-peer', 'bracket-peer-p', band)[0]['id']
    evidence['topology'] = {
        'shared_prerequisite': p_id, 'independent_prerequisite': i_id,
        'failed_prerequisite': f_id, 'succeeding_prerequisite': g_id,
        'sub_s1_shared_only': s1_id, 'sub_s2_shared_plus_independent': s2_id,
        'sub_blocked_by_failure': b_id, 'foreign_publisher_prerequisite': peer_id}

    # ---- 幂等与冲突约定 -------------------------------------------------
    replay_s1 = intake(run, 'bracket-sub-s1', band, depends_on=[p_id])[0]
    replay_s2_reordered = intake(run, 'bracket-sub-s2', band, depends_on=[i_id, p_id])[0]
    assert replay_s1 == {'id': s1_id, 'replay': True}, replay_s1
    assert replay_s2_reordered == {'id': s2_id, 'replay': True}, replay_s2_reordered
    changed = call('intake', {'sender': run, 'key': 'bracket-sub-s1', 'band': band,
                              'item': 'index-bracket-sub-s1',
                              'depends_on': [p_id, i_id]}, 409)[0]
    dropped = call('intake', {'sender': run, 'key': 'bracket-sub-s2', 'band': band,
                              'item': 'index-bracket-sub-s2'}, 409)[0]
    foreign_ref = call('intake', {'sender': run, 'key': 'bracket-foreign-ref', 'band': band,
                                  'item': 'index-bracket-foreign-ref',
                                  'depends_on': [peer_id]}, 409)[0]
    assert changed['code'] == 'intake_conflict', changed
    assert dropped['code'] == 'intake_conflict', dropped
    assert foreign_ref['code'] == 'dependency_sender_mismatch', foreign_ref
    evidence['idempotency'] = {
        'same_list_replay': replay_s1, 'reordered_list_replay': replay_s2_reordered,
        'changed_list_conflict': changed['code'], 'dropped_list_conflict': dropped['code'],
        'cross_sender_reference_rejected': foreign_ref['code']}

    # ---- 共享前置先领取，持有旧线长租约，切流后才交付结果 ---------------
    p_lease = expect_lease(band, p_id, 15_000)
    ticket = next_crossing(band)
    transfer = activate(ticket)
    new_pool = ticket['target']
    assert p_lease['pool'] == ticket['origin'], (p_lease, ticket)
    assert transfer['id'] == ticket['id'] and transfer['activated'] is not None
    state_routes = {row['band']: row for row in call('state')[0]['routes']}
    assert state_routes[band]['pool'] == new_pool
    evidence['crossing'] = {'ticket': ticket, 'activated': transfer,
                            'old_pool': ticket['origin'], 'new_pool': new_pool,
                            'old_lease_epoch': p_lease['epoch'],
                            'new_epoch': ticket['epoch'] + 1}

    # ---- 其余前置与无依赖探针在新线上处理 -------------------------------
    i_lease = expect_lease(band, i_id, 8_000)
    assert i_lease['pool'] == new_pool, i_lease
    i_receipt = complete(i_lease, 'done')

    f_lease = expect_lease(band, f_id, 8_000)
    assert f_lease['pool'] == new_pool, f_lease
    f_receipt = complete(f_lease, 'failed')

    b_detail_before_g = job_detail(b_id)
    assert b_detail_before_g['claimable'] is False
    block_f = b_detail_before_g['dependency_block']
    assert block_f['code'] == 'dependency_failed' and block_f['failed'] == [f_id], block_f
    assert str(f_id) in block_f['reason'], block_f['reason']
    evidence['blocking_after_failure'] = block_f

    g_lease = expect_lease(band, g_id, 8_000)
    assert g_lease['pool'] == new_pool, g_lease
    g_receipt = complete(g_lease, 'done')

    # 另一项前置成功后，失败阻塞仍不可放行
    b_detail_after_g = job_detail(b_id)
    assert b_detail_after_g['claimable'] is False
    block_g = b_detail_after_g['dependency_block']
    assert block_g['code'] == 'dependency_failed' and block_g['failed'] == [f_id], block_g
    assert b_detail_after_g['depends_on'] == sorted([f_id, g_id])
    evidence['blocking_after_other_success'] = block_g

    peer_lease = expect_lease(band, peer_id, 8_000)
    assert peer_lease['pool'] == new_pool, peer_lease
    complete(peer_lease, 'done')

    # 切流后登记的无依赖请求必须由新线正常发放并完成
    n_id = intake(run, 'bracket-free-after-switch', band)[0]['id']
    n_lease = expect_lease(band, n_id, 8_000)
    assert n_lease['pool'] == new_pool and n_lease['epoch'] == ticket['epoch'] + 1, n_lease
    n_receipt = complete(n_lease, 'done')
    evidence['free_request_on_new_line'] = {'id': n_id, 'lease': n_lease, 'result': n_receipt}

    # 短暂持续领取，确认失败阻塞子请求始终不会被发出
    rogue = []
    probe_deadline = time.monotonic() + 0.6
    while time.monotonic() < probe_deadline:
        payload = claim_once(band)
        if payload['lease']:
            rogue.append(payload['lease']['id'])
            complete(payload['lease'])
        time.sleep(0.01)
    assert b_id not in rogue, rogue
    evidence['failure_branch_never_claimed'] = rogue

    # ---- 500ms 验收：持续领取客户端等待共享前置结果进入新线前缀 --------
    captured = {s1_id: None, s2_id: None}
    claim_samples = []
    claim_errors = []
    stop = threading.Event()

    def continuous_claimer():
        while not stop.is_set():
            try:
                payload = claim_once(band, 4_000)
            except Exception as error:  # 演练客户端不因单次抖动退出
                claim_errors.append(repr(error))
                time.sleep(0.02)
                continue
            now_ns = time.monotonic_ns()
            lease = payload.get('lease')
            claim_samples.append({'at_ns': now_ns, 'lease': lease['id'] if lease else None,
                                   'visible_through': payload.get('visible_through'),
                                   'pool': payload.get('route', {}).get('pool')})
            if lease and lease['id'] in captured and captured[lease['id']] is None:
                receipt = complete(lease, 'done')
                captured[lease['id']] = {'at_ns': now_ns, 'lease': lease, 'receipt': receipt}
            elif lease:
                complete(lease, 'done')
            time.sleep(POLL_INTERVAL)

    worker = threading.Thread(target=continuous_claimer, name='bracket-claimer', daemon=True)
    worker.start()
    time.sleep(0.05)  # 让持续领取先进入轮询节奏

    settle_started = time.monotonic_ns()
    p_receipt = complete(p_lease, 'done')  # 旧线凭据在切换后仍可交付
    settle_finished = time.monotonic_ns()
    p_event = p_receipt['event']
    assert p_receipt['pool'] == ticket['origin'] and p_receipt['epoch'] == p_lease['epoch'], p_receipt

    prefix_seen = {'at_ns': None, 'head': None}

    def prefix_watcher():
        while prefix_seen['at_ns'] is None:
            head = prefix_head(new_pool)
            if head is not None and head >= p_event:
                prefix_seen['at_ns'] = time.monotonic_ns()
                prefix_seen['head'] = head
                return
            time.sleep(0.005)

    watcher = threading.Thread(target=prefix_watcher, name='bracket-prefix-watch', daemon=True)
    watcher.start()

    s1_record = until(lambda: captured[s1_id], seconds=8)
    s2_record = until(lambda: captured[s2_id], seconds=8)
    watcher.join(timeout=5)
    stop.set()
    worker.join(timeout=3)

    s1_ns = s1_record['at_ns']
    s2_ns = s2_record['at_ns']
    release_ms = round((s1_ns - prefix_seen['at_ns']) / 1_000_000, 2)
    settle_to_s1_ms = round((s1_ns - settle_finished) / 1_000_000, 2)
    settle_to_s1_start_ms = round((s1_ns - settle_started) / 1_000_000, 2)
    client_seen = next((sample['at_ns'] for sample in claim_samples
                        if sample['visible_through'] is not None and sample['visible_through'] >= p_event),
                       None)
    client_wait_ms = round((s1_ns - client_seen) / 1_000_000, 2) if client_seen else None

    assert s1_record['lease']['pool'] == new_pool, s1_record['lease']
    assert s1_record['lease']['epoch'] == ticket['epoch'] + 1, s1_record['lease']
    assert s1_record['receipt']['event'] is not None
    assert s2_record['lease']['pool'] == new_pool and s2_record['lease']['epoch'] == ticket['epoch'] + 1
    assert prefix_seen['at_ns'] is not None and prefix_seen['head'] >= p_event
    # 任务规定的硬指标：最后一个前置结果进入新线可核对前缀后 500ms 内拿到子请求
    assert release_ms <= CLAIM_SLA_MS, {'release_ms': release_ms, 'sla': CLAIM_SLA_MS}
    assert client_wait_ms is None or client_wait_ms <= CLAIM_SLA_MS
    assert not claim_errors, claim_errors[:3]

    evidence['timing'] = {
        'last_prerequisite_event': p_event,
        'new_line_prefix_head': prefix_seen['head'],
        'prefix_observe_to_s1_ms': release_ms,
        'client_prefix_observation_to_s1_ms': client_wait_ms,
        'settle_return_to_s1_ms': settle_to_s1_ms,
        'settle_start_to_s1_ms': settle_to_s1_start_ms,
        'claim_poll_interval_ms': POLL_INTERVAL * 1000,
        'sla_ms': CLAIM_SLA_MS,
        's1_lease': s1_record['lease'], 's1_receipt': s1_record['receipt'],
        's2_lease': s2_record['lease'], 's2_receipt': s2_record['receipt'],
        'claim_samples': len(claim_samples)}

    # ---- 终态与双边前缀核对 ---------------------------------------------
    s1_detail = job_detail(s1_id)
    s2_detail = job_detail(s2_id)
    b_final = job_detail(b_id)
    p_final = job_detail(p_id)
    assert s1_detail['job']['state'] == 'done' and s2_detail['job']['state'] == 'done'
    assert p_final['job']['state'] == 'done'
    assert b_final['job']['state'] == 'ready' and b_final['dependency_block']['code'] == 'dependency_failed'
    mirrors = paired()
    assert all(side['matched'] for side in mirrors['pools']), mirrors
    evidence['final'] = {
        's1_state': s1_detail['job']['state'], 's2_state': s2_detail['job']['state'],
        'shared_state': p_final['job']['state'], 'blocked_state': b_final['job']['state'],
        'blocked_reason': b_final['blocked_reason'], 'mirrors': mirrors}
    return evidence
