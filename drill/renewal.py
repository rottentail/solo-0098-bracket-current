"""续期专项演练：12 条不同截止穿过一次切换 + 续期/到期重领竞争证明。

运行（Compose 内，与既有演练同一入口）：
    docker compose run --rm --no-deps load python -m drill.run --workflow renewal

也可对任意已启动的入口运行：
    DESK_URL=http://127.0.0.1:18080 python -m drill.run --workflow renewal

输出是一份 JSON 证据：12 条请求的截止与跨线归属、续期延迟分位、
幂等重投/内容冲突/三倍上限的精确结果，以及竞争每一轮的确切分类。
"""
import math
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from current.config import DESK_URL
from current.transport import exchange

SCENE_BAND = 'silt'   # 12 条不同截止的跨切换队列
RACE_BAND = 'shelf'   # 续期与到期重领竞争专用条带

# 12 个互不相同的初次领取时长（毫秒），即 12 个不同截止的来源。
# 前 6 条在切换前由旧线首发并续期；后 6 条在切换后由新线领取。
TWELVE_DURATIONS = (
    4200, 4800, 5400, 6100, 6800, 7600,   # O0..O5：旧线（切换前）
    3900, 4500, 5200, 5900, 6600, 7300,   # N0..N5：新线（切换后）
)
RACE_ROUNDS = 14
RACE_OFFSET_MS = (-150, -80, -30, 0, 30, 90, 150)
RACE_DURATIONS = (420, 520, 640, 780, 900)


def percentile(samples, rank):
    if not samples:
        return 0.0
    ordered = sorted(samples)
    return round(ordered[math.ceil(rank * len(ordered)) - 1], 2)


def api(origin, path, body=None, timeout=6):
    start = time.monotonic_ns()
    status, payload = exchange(origin, '/api/' + path, body, timeout=timeout)
    elapsed = (time.monotonic_ns() - start) / 1_000_000
    return status, payload, round(elapsed, 3)


def must_ok(origin, path, body=None):
    status, payload, elapsed = api(origin, path, body)
    if status != 200:
        raise RuntimeError(f'{path} 期望 200，实际 {status}: {payload}')
    return payload, elapsed


def must_code(origin, path, body, status, code):
    actual_status, payload, elapsed = api(origin, path, body)
    if actual_status != status or payload.get('code') != code:
        raise RuntimeError(f'{path} 期望 {status}/{code}，实际 {actual_status}/{payload}')
    return payload, elapsed


def intake(origin, run, key, band, item=None):
    return must_ok(origin, 'intake', {'sender': run, 'key': key, 'band': band,
                                      'item': item or f'index-{key}'})[0]


def claim_one(origin, band, lease_ms):
    payload, elapsed = must_ok(origin, 'claim', {'band': band, 'lease_ms': lease_ms})
    return payload['lease'], elapsed


def claim_for_job(origin, band, job_id, lease_ms, seconds=12):
    """领取指定任务；镜像前缀落后时按既有演练约定轮询，直到该接收号可见。"""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        lease, _elapsed = claim_one(origin, band, lease_ms)
        if lease is not None:
            if lease['id'] == job_id:
                return lease
            raise RuntimeError(f'领取到接收号 {lease["id"]}，本次期望 {job_id}')
        time.sleep(0.02)
    raise RuntimeError(f'{seconds}s 内未能从条带 {band} 领取任务 {job_id}（候选卷前缀可能落后）')


def current_route(origin, band):
    state, _ = must_ok(origin, 'state')
    return next(row for row in state['routes'] if row['band'] == band)


def switch_once(origin, band):
    """固定前缀并确认一次切换；候选未核对时按既有协议轮询同一申请。"""
    route = current_route(origin, band)
    target = 'mist' if route['pool'] == 'reed' else 'reed'
    ticket, _ = must_ok(origin, 'crossings', {'band': band, 'target': target})
    ticket_id = ticket['id']
    deadline = time.monotonic() + 12
    while time.monotonic() < deadline:
        status, payload, _ = api(origin, f'crossings/{ticket_id}/activate', {})
        if status == 200:
            return route, target, ticket, payload
        if status != 409 or payload.get('code') != 'candidate_unverified':
            raise RuntimeError(f'切换确认失败 {status}: {payload}')
        time.sleep(0.02)
    raise RuntimeError('12 秒内候选前缀始终未核对通过')


def wait_lease_expired(origin, job_id, seconds=6):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        job, _ = must_ok(origin, f'job/{job_id}')
        if not job['lease_live']:
            return job
        time.sleep(0.02)
    raise RuntimeError(f'任务 {job_id} 租约未在 {seconds}s 内失效')


def fanout_same_op(origin, token, op, extend_ms, calls, latencies):
    body = {'token': token, 'renew_key': op, 'extend_ms': extend_ms}

    def fire(_index):
        return api(origin, 'renew', body)

    with ThreadPoolExecutor(max_workers=calls) as pool:
        results = list(pool.map(fire, range(calls)))
    latencies.extend(elapsed for _s, _p, elapsed in results)
    statuses = {status for status, _p, _e in results}
    payloads = [payload for _s, payload, _e in results]
    if statuses != {200}:
        raise RuntimeError(f'同操作并发重投出现非 200: {statuses}')
    non_replay = [p for p in payloads if not p.get('replay')]
    replays = [p for p in payloads if p.get('replay')]
    deadlines = {p['deadline'] for p in payloads}
    if len(non_replay) != 1 or len(replays) != calls - 1 or len(deadlines) != 1:
        raise RuntimeError(f'同操作 {calls} 次重投未收敛为一个新截止: '
                           f'first={len(non_replay)} replay={len(replays)} deadlines={deadlines}')
    first = non_replay[0]
    return {'calls': calls, 'first_commits': 1, 'replays': len(replays),
            'single_deadline': next(iter(deadlines)),
            'sequence': first['sequence'], 'p95_ms': percentile([e for _s, _p, e in results], .95)}


def twelve_crossing(origin, run, latencies):
    band = SCENE_BAND
    route0 = current_route(origin, band)
    old_pool, old_epoch = route0['pool'], route0['epoch']
    records = []
    old_leases = []

    # —— 阶段一：前 6 条请求在切换前从旧线首发，截止互不相同。 ——
    for i, duration in enumerate(TWELVE_DURATIONS[:6]):
        receipt = intake(origin, run, f't12-o{i}', band)
        lease = claim_for_job(origin, band, receipt['id'], duration)
        if lease is None or lease['id'] != receipt['id']:
            raise RuntimeError(f'O{i} 领取到了别的任务: {lease}')
        if lease['pool'] != old_pool or lease['epoch'] != old_epoch:
            raise RuntimeError(f'O{i} 首发线路归属错误: {lease["pool"]} ep{lease["epoch"]}')
        records.append({'index': i, 'phase': 'old_first', 'job': receipt['id'],
                       'lease_ms': duration, 'original_deadline': lease['deadline'],
                       'pool': lease['pool'], 'epoch': lease['epoch'],
                       'token': lease['token']})
        old_leases.append({'index': i, 'lease': lease, 'duration': duration})

    # —— 阶段二：切换前为 6 条旧凭据各做一次续期（不同操作键、不同延长量）。 ——
    pre_deadlines = {}
    for item in old_leases:
        i, lease, duration = item['index'], item['lease'], item['duration']
        extend = 900 + i * 150
        body = {'token': lease['token'], 'renew_key': f'{run}-o-pre-{i}', 'extend_ms': extend}
        receipt, elapsed = must_ok(origin, 'renew', body)
        latencies.append(elapsed)
        if receipt['replay'] or receipt['deadline'] != lease['deadline'] + extend:
            raise RuntimeError(f'O{i} 首次续期截止计算错误: {receipt}')
        if receipt['pool'] != old_pool or receipt['epoch'] != old_epoch or receipt['attempt'] != 1:
            raise RuntimeError(f'O{i} 续期改变了同一次领取的归属/尝试')
        pre_deadlines[i] = receipt['deadline']
        lease['deadline'] = receipt['deadline']
        item['pre_extend'] = extend

    # 同一操作顺序重投多次：只返回同一个新截止，且标记 replay。
    tok0 = old_leases[0]['lease']['token']
    op0 = f'{run}-o-pre-0'
    retry_bodies = [{'token': tok0, 'renew_key': op0, 'extend_ms': old_leases[0]['pre_extend']}]
    retry_deadlines = []
    for _ in range(3):
        receipt, elapsed = must_ok(origin, 'renew', retry_bodies[0])
        latencies.append(elapsed)
        if not receipt['replay'] or receipt['deadline'] != pre_deadlines[0]:
            raise RuntimeError('同操作重投未返回原新截止')
        retry_deadlines.append(receipt['deadline'])
    # 同键但内容不一致：必须给出明确冲突结果。
    conflict, elapsed = must_code(
        origin, 'renew',
        {'token': tok0, 'renew_key': op0, 'extend_ms': old_leases[0]['pre_extend'] + 100},
        409, 'renewal_conflict')
    latencies.append(elapsed)

    # 同一操作 12 个并发重发：只产生一个新截止。
    fan = fanout_same_op(origin, old_leases[1]['lease']['token'], f'{run}-fan-o1', 4321, 12, latencies)
    old_leases[1]['lease']['deadline'] = fan['single_deadline']

    # —— 阶段三：一次切换穿过全部在途旧凭据。 ——
    _route_before, target_pool, ticket, transfer = switch_once(origin, band)
    new_epoch = old_epoch + 1
    if transfer['origin'] != old_pool or transfer['target'] != target_pool \
            or transfer['epoch'] != old_epoch or transfer['activated'] is None:
        raise RuntimeError(f'切换回执异常: {transfer}')

    # —— 阶段四：切换后持有旧线凭据仍可续期，归属仍是旧线路/旧代次/同一次尝试。 ——
    post = []
    before_original = []
    for item in old_leases:
        i, lease, duration = item['index'], item['lease'], item['duration']
        extend = 300 + i * 100
        body = {'token': lease['token'], 'renew_key': f'{run}-o-post-{i}', 'extend_ms': extend}
        receipt, elapsed = must_ok(origin, 'renew', body)
        latencies.append(elapsed)
        if receipt['replay']:
            raise RuntimeError(f'O{i} 切换后续期被误判为重放')
        if receipt['pool'] != old_pool or receipt['epoch'] != old_epoch:
            raise RuntimeError(f'O{i} 切换后续期错记到新线路')
        if receipt['deadline'] != lease['deadline'] + extend:
            raise RuntimeError(f'O{i} 切换后续期截止计算错误')
        before_original.append(receipt['now'] < records[i]['original_deadline'])
        post.append({'index': i, 'op': receipt['op'], 'extend_ms': extend,
                     'previous_deadline': receipt['previous_deadline'],
                     'deadline': receipt['deadline'], 'now': receipt['now'],
                     'before_original_cutoff': receipt['now'] < records[i]['original_deadline'],
                     'pool': receipt['pool'], 'epoch': receipt['epoch']})
        lease['deadline'] = receipt['deadline']

    # —— 阶段五：切换后的 6 条新请求从新线首发，6 个截止与前 6 条互不相同。 ——
    new_leases = []
    for j, duration in enumerate(TWELVE_DURATIONS[6:]):
        i = 6 + j
        receipt = intake(origin, run, f't12-n{j}', band)
        lease = claim_for_job(origin, band, receipt['id'], duration)
        if lease is None or lease['id'] != receipt['id']:
            raise RuntimeError(f'N{j} 领取到了别的任务: {lease}')
        if lease['pool'] != target_pool or lease['epoch'] != new_epoch:
            raise RuntimeError(f'N{j} 新线领取归属错误: {lease["pool"]} ep{lease["epoch"]}')
        records.append({'index': i, 'phase': 'new_after_switch', 'job': receipt['id'],
                        'lease_ms': duration, 'original_deadline': lease['deadline'],
                        'pool': lease['pool'], 'epoch': lease['epoch'],
                        'token': lease['token']})
        new_leases.append(lease)

    deadlines = [row['original_deadline'] for row in records]
    if len(set(deadlines)) != 12:
        raise RuntimeError('12 条请求的截止存在重复')

    # —— 全部处置仍按各自同一次领取登记；旧线结果记旧线代次，新线结果记新代次。 ——
    old_results = []
    for item in old_leases:
        receipt, _ = must_ok(origin, 'settle',
                             {'token': item['lease']['token'], 'outcome': 'done', 'delay_ms': 0})
        if receipt['id'] != item['lease']['id'] or receipt['pool'] != old_pool \
                or receipt['epoch'] != old_epoch:
            raise RuntimeError('旧线凭据结果未按原领取登记')
        old_results.append({'job': receipt['id'], 'event': receipt['event'],
                            'pool': receipt['pool'], 'epoch': receipt['epoch']})
    new_results = []
    for lease in new_leases:
        receipt, _ = must_ok(origin, 'settle',
                             {'token': lease['token'], 'outcome': 'done', 'delay_ms': 0})
        if receipt['id'] != lease['id'] or receipt['pool'] != target_pool \
                or receipt['epoch'] != new_epoch:
            raise RuntimeError('新线凭据结果归属错误')
        new_results.append({'job': receipt['id'], 'event': receipt['event'],
                            'pool': receipt['pool'], 'epoch': receipt['epoch']})

    job0, _ = must_ok(origin, f'job/{records[0]["job"]}')
    return {
        'band': band,
        'switch': {'origin': old_pool, 'origin_epoch': old_epoch,
                   'target': target_pool, 'new_epoch': new_epoch,
                   'opened': ticket['opened'], 'activated': transfer['activated'],
                   'transfer_id': ticket['id']},
        'twelve_deadlines': records,
        'deadlines_all_distinct': True,
        'old_line_renewals_before_switch': [
            {'index': i, 'op': f'{run}-o-pre-{i}', 'extend_ms': item['pre_extend'],
             'deadline': pre_deadlines[i]} for i, item in enumerate(old_leases)],
        'same_op_sequential_retries': {'op': op0, 'calls': 3,
                                       'all_replay_same_deadline': len(set(retry_deadlines)) == 1,
                                       'deadline': retry_deadlines[0]},
        'retry_content_conflict': {'op': op0, 'code': conflict['code'],
                                   'message': conflict['message']},
        'same_op_concurrent_fanout': fan,
        'old_line_renewals_after_switch': post,
        'post_switch_before_original_cutoff_count': sum(before_original),
        'settled_under_same_claim': {'old_line': old_results, 'new_line': new_results},
        'job0_renewal_history': [{'op': r['op_id'], 'seq': r['seq'],
                                  'extend_ms': r['extend_ms'],
                                  'after_deadline': r['after_deadline']}
                                 for r in job0['renewals']],
        'job0_final_state': job0['job']['state'],
    }


def cap_boundary(origin, run):
    """三倍累计上限的精确边界：恰好 3 倍允许，再多 1ms 明确拒绝。"""
    job_id = intake(origin, run, 'cap', RACE_BAND, 'cap-index')['id']
    lease = claim_for_job(origin, RACE_BAND, job_id, 1000)
    if lease['id'] != job_id:
        raise RuntimeError('上限演练领取到错误任务')
    token = lease['token']
    steps = []
    for k, extend in enumerate((1000, 1000, 1000)):
        receipt, _ = must_ok(origin, 'renew',
                             {'token': token, 'renew_key': f'{run}-cap-{k}', 'extend_ms': extend})
        if receipt['renewed_ms'] != 1000 * (k + 1):
            raise RuntimeError('累计续期量记账错误')
        steps.append({'op': f'{run}-cap-{k}', 'extend_ms': extend,
                      'renewed_ms': receipt['renewed_ms'], 'deadline': receipt['deadline'],
                      'replay': receipt['replay']})
    over, _ = must_code(origin, 'renew',
                        {'token': token, 'renew_key': f'{run}-cap-over', 'extend_ms': 1},
                        409, 'renewal_cap_exceeded')
    replay, _ = must_ok(origin, 'renew',
                        {'token': token, 'renew_key': f'{run}-cap-1', 'extend_ms': 1000})
    mismatch, _ = must_code(origin, 'renew',
                           {'token': token, 'renew_key': f'{run}-cap-0', 'extend_ms': 999},
                           409, 'renewal_conflict')
    must_ok(origin, 'settle', {'token': token, 'outcome': 'done', 'delay_ms': 0})
    job, _ = must_ok(origin, f'job/{job_id}')
    return {
        'initial_ms': 1000, 'cap_extend_ms': 3000,
        'boundary_steps': steps,
        'exactly_cap_accepted': steps[-1]['renewed_ms'] == 3000,
        'over_cap_result': {'status': 409, 'code': over['code'], 'details': over['details']},
        'replay_after_later_ops': {'replay': replay['replay'],
                                   'returns_original_deadline': replay['deadline'] == steps[1]['deadline']},
        'same_key_mismatch_result': mismatch['code'],
        'persisted_renewal_rows': len(job['renewals']),
        'job_final_state': job['job']['state'],
    }


def ordered_race(origin, run):
    """两条确定的先后次序，给出确切结果（不依赖调度运气）。"""
    # 次序一：续期在截止前合法成立 -> 紧随的到期重领不得为同一任务签发新尝试。
    a_id = intake(origin, run, 'ord-renew-first', RACE_BAND, 'race-order-a')['id']
    a = claim_for_job(origin, RACE_BAND, a_id, 1200)
    if a['id'] != a_id:
        raise RuntimeError('次序一目标任务领取错误')
    renew_a, _ = must_ok(origin, 'renew',
                         {'token': a['token'], 'renew_key': f'{run}-ord-a-renew',
                          'extend_ms': 1800})
    reclaim_a, _ = must_ok(origin, 'claim', {'band': RACE_BAND, 'lease_ms': 5000})
    claim_a_lease = reclaim_a['lease']
    job_a, _ = must_ok(origin, f'job/{a_id}')
    renew_first_holds = (
        len(job_a['attempts']) == 1
        and job_a['attempts'][0]['deadline'] == renew_a['deadline']
        and (claim_a_lease is None or claim_a_lease.get('id') != a_id)
    )
    settle_a, _ = must_ok(origin, 'settle',
                          {'token': a['token'], 'outcome': 'done', 'delay_ms': 0})

    # 次序二：先等到期、重领签发新尝试 -> 迟到续期必须被明确拒绝，旧凭据不可复活。
    b_id = intake(origin, run, 'ord-reclaim-first', RACE_BAND, 'race-order-b')['id']
    b = claim_for_job(origin, RACE_BAND, b_id, 260)
    if b['id'] != b_id:
        raise RuntimeError('次序二目标任务领取错误')
    wait_lease_expired(origin, b_id)
    reclaim_b, _ = must_ok(origin, 'claim', {'band': RACE_BAND, 'lease_ms': 5000})
    new_b = reclaim_b['lease']
    if new_b is None or new_b['id'] != b_id or new_b['attempt'] != 2:
        raise RuntimeError(f'到期重领未签发同任务第 2 次尝试: {reclaim_b}')
    late_status, late_renew, _ = api(origin, 'renew',
                                     {'token': b['token'], 'renew_key': f'{run}-ord-b-late',
                                      'extend_ms': 100})
    old_settle_status, old_settle, _ = api(origin, 'settle',
                                           {'token': b['token'], 'outcome': 'done', 'delay_ms': 0})
    new_settle, _ = must_ok(origin, 'settle',
                            {'token': new_b['token'], 'outcome': 'done', 'delay_ms': 0})
    job_b, _ = must_ok(origin, f'job/{b_id}')
    old_renew_rows = [r for r in job_b['renewals'] if r['token'] == b['token']]
    reclaim_first_holds = (
        late_status == 409 and late_renew.get('code') == 'lease_superseded'
        and old_settle_status == 409 and old_settle.get('code') == 'lease_elapsed'
        and not old_renew_rows
        and [row['attempt'] for row in job_b['attempts']] == [1, 2]
        and job_b['attempts'][1]['outcome'] == 'done'
        and new_settle['pool'] == b['pool'] and new_settle['epoch'] == b['epoch']
    )
    return {
        'renew_before_reclaim': {
            'exact_result': 'renewal_committed_then_claim_found_no_expired_lease',
            'renew_deadline': renew_a['deadline'],
            'claim_returned_lease': None if claim_a_lease is None else {
                'id': claim_a_lease['id'], 'attempt': claim_a_lease['attempt']},
            'attempts_after': [row['attempt'] for row in job_a['attempts']],
            'settle_under_same_claim_event': settle_a['event'],
            'holds': renew_first_holds,
        },
        'reclaim_before_late_renew': {
            'exact_result': 'new_attempt_issued_then_late_renew_rejected',
            'new_attempt': new_b['attempt'], 'new_token_pool': new_b['pool'],
            'late_renew_status': late_status, 'late_renew_code': late_renew.get('code'),
            'late_renew_details': late_renew.get('details'),
            'old_token_settle_status': old_settle_status,
            'old_token_settle_code': old_settle.get('code'),
            'old_credential_renewal_rows': len(old_renew_rows),
            'attempts_after': [{'attempt': row['attempt'], 'outcome': row['outcome']}
                               for row in job_b['attempts']],
            'new_attempt_result_event': new_settle['event'],
            'holds': reclaim_first_holds,
        },
        'invariant': '写事务串行化 + 事务内重读裁决：先成立的合法状态起效，后到操作看到既成状态',
    }


def concurrent_race(origin, run, latencies):
    """在截止边界两侧扫过发起偏移，逐轮记录确切分类并校验唯一生效状态。"""
    counts = {'renewal_effective': 0, 'reclaim_effective': 0}
    rounds = []
    for r in range(RACE_ROUNDS):
        offset = RACE_OFFSET_MS[r % len(RACE_OFFSET_MS)]
        duration = RACE_DURATIONS[r % len(RACE_DURATIONS)]
        job_id = intake(origin, run, f'cr-{r}', RACE_BAND, f'race-round-{r}')['id']
        lease = claim_for_job(origin, RACE_BAND, job_id, duration)
        if lease['id'] != job_id:
            raise RuntimeError(f'竞争轮 {r} 领取目标错误')
        token, deadline = lease['token'], lease['deadline']
        extend = 3 * duration  # 若续期先合法成立，新截止远在边界之外
        op = f'{run}-cr-{r}'

        fire_at = deadline + offset
        while time.time() * 1000 < fire_at:
            time.sleep(0.001)
        barrier = Barrier(2)
        outcome = {}

        def do_renew():
            barrier.wait()
            outcome['renew'] = api(origin, 'renew',
                                   {'token': token, 'renew_key': op, 'extend_ms': extend})

        def do_claim():
            barrier.wait()
            outcome['claim'] = api(origin, 'claim', {'band': RACE_BAND, 'lease_ms': 5000})

        with ThreadPoolExecutor(max_workers=2) as workers:
            futures = [workers.submit(do_renew), workers.submit(do_claim)]
            for future in futures:
                future.result()

        renew_status, renew_payload, renew_elapsed = outcome['renew']
        claim_status, claim_payload, _claim_elapsed = outcome['claim']
        latencies.append(renew_elapsed)
        new_claim = claim_payload.get('lease')
        job, _ = must_ok(origin, f'job/{job_id}')
        old_rows = [row for row in job['renewals'] if row['token'] == token]

        if renew_status == 200 and not renew_payload.get('replay') and old_rows \
                and len(job['attempts']) == 1:
            cls = 'renewal_effective'
            if job['attempts'][0]['deadline'] != renew_payload['deadline']:
                raise RuntimeError(f'轮 {r}: 续期截止未持久化')
            if new_claim is not None and new_claim.get('id') == job_id \
                    and new_claim.get('attempt') == 2:
                raise RuntimeError(f'轮 {r}: 续期成立同时又签发新尝试，违反唯一生效')
            settle, _ = must_ok(origin, 'settle', {'token': token, 'outcome': 'done'})
            if settle['id'] != job_id:
                raise RuntimeError(f'轮 {r}: 续期凭据处置错任务')
        else:
            if not (new_claim and new_claim.get('id') == job_id
                    and new_claim.get('attempt') == 2 and len(job['attempts']) == 2):
                raise RuntimeError(f'轮 {r}: 续期未成立但也未见同任务新尝试: '
                                    f'renew={renew_status}/{renew_payload.get("code")} '
                                    f'claim={claim_status}/{claim_payload} job={job}')
            if renew_status != 409 or renew_payload.get('code') not in (
                    'lease_superseded', 'lease_elapsed') or old_rows:
                raise RuntimeError(f'轮 {r}: 新尝试已签发但旧续期状态异常: {renew_payload}')
            cls = 'reclaim_effective'
            old_status, old_result, _ = api(origin, 'settle',
                                            {'token': token, 'outcome': 'done'})
            if old_status != 409 or old_result.get('code') != 'lease_elapsed':
                raise RuntimeError(f'轮 {r}: 旧凭据在新尝试后仍可处置: {old_status}/{old_result}')
            must_ok(origin, 'settle', {'token': new_claim['token'], 'outcome': 'done'})

        counts[cls] += 1
        rounds.append({'round': r, 'offset_ms': offset, 'lease_ms': duration,
                       'class': cls, 'renew_status': renew_status,
                       'renew_code': renew_payload.get('code'),
                       'claim_attempt': (new_claim or {}).get('attempt'),
                       'attempts': [row['attempt'] for row in job['attempts']]})

    if sum(counts.values()) != RACE_ROUNDS:
        raise RuntimeError('竞争轮次分类计数不等于总轮数')
    return {'rounds': RACE_ROUNDS, 'offset_sweep_ms': list(RACE_OFFSET_MS),
            'exact_counts': counts, 'rounds_detail': rounds,
            'proof': '每轮由 SQLite BEGIN IMMEDIATE 写锁串行化；裁决在事务内重读，'
                     '故只有先合法成立的状态生效，且旧凭据不可能在新尝试后复活'}


def renewal_workflow(run, origin=None):
    origin = origin or DESK_URL
    latencies = []
    twelve = twelve_crossing(origin, run, latencies)
    cap = cap_boundary(origin, run)
    ordered = ordered_race(origin, run)
    concurrent = concurrent_race(origin, run, latencies)
    p95 = percentile(latencies, 0.95)
    p50 = percentile(latencies, 0.50)
    result = {
        'run': run,
        'origin': origin,
        'renew_calls_measured': len(latencies),
        'renew_latency_ms': {'p50': p50, 'p95': p95, 'max': round(max(latencies), 2),
                             'limit_p95': 200},
        'p95_within_200ms': p95 <= 200,
        'twelve_request_crossing': twelve,
        'cap_three_times': cap,
        'race_ordered_exact': ordered,
        'race_concurrent': concurrent,
    }
    if not result['p95_within_200ms']:
        raise RuntimeError(f'续期 P95={p95}ms 超过 200ms')
    if not (cap['exactly_cap_accepted'] and cap['over_cap_result']['code'] == 'renewal_cap_exceeded'):
        raise RuntimeError('三倍上限边界证据不成立')
    if not (ordered['renew_before_reclaim']['holds'] and ordered['reclaim_before_late_renew']['holds']):
        raise RuntimeError('确定性竞争次序证据不成立')
    return result
