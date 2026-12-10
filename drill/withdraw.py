"""r003 验收：按发布者 / 条带 / 闭合接收号区间撤回。

场景在一个独立运行区内构造：
- 同一发布者的 64 条候选由四路写入线程并发登记，每条都做接收回执重投；
- 区间内还交错 8 条其他发布者请求（数值落在闭合区间内但发布者不同）；
- 区间外下方 2 条、上方 2 条同发布者新请求；
- 1 条曾由切流前旧线领取、100ms 短租约过期的请求，且落在区间内；
- 先做一次 reed/mist 切流，再让四路领取线程与同一次撤回真实竞争；
- 撤回必须在 500ms 内返回完整逐项回执，同键重发得到原回执，GET 可查；
- 领取先成立的任务用原凭据完成结果权；撤回先成立的任务永不再被领取；
- 两个独立卷追平后，逐序列核对撤回裁决与全部去向。
"""
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock, Thread

from current.config import POOL_URLS
from current.transport import exchange
from .client import call, until
from .crossings import activate, next_crossing, paired
from .tasks import claim, complete

BAND = 'silt'
CANDIDATES = 64
WRITERS = 4
CLAIMERS = 4
OTHER_PUBLISHER_JOBS = 8
CLAIM_LEASE_MS = 15_000
WITHDRAW_LATENCY_LIMIT_MS = 500


def job_detail(seq):
    return call(f'job/{seq}')[0]


def route_now():
    return next(route for route in call('state')[0]['routes'] if route['band'] == BAND)


def pool_get(pool, path):
    status, data = exchange(POOL_URLS[pool], path, timeout=3)
    if status != 200:
        raise RuntimeError(f'镜像 {pool} {path}: HTTP {status}, {data}')
    return data


def wait_heads(head, seconds=8):
    def reached():
        for url in POOL_URLS.values():
            try:
                status, proof = exchange(url, '/witness', timeout=2)
            except OSError:
                return False
            if status != 200 or proof.get('head', 0) < head:
                return False
        return True
    return until(reached, seconds)


def wait_replica_receipt(wid, seconds=10):
    def ready():
        payload = call(f'withdrawals/{wid}/replicas')[0]
        pools = payload['pools']
        if len(pools) == len(POOL_URLS) and all(
                p['status'] == 'ready' and p.get('receipt') for p in pools):
            return payload
        return None
    return until(ready, seconds)


def claim_target(target_id, duration, preheld, seconds=8):
    """领取直到拿到指定接收号；若队首是更早的前置任务，顺带承接并立即完成。"""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        lease = claim(BAND, duration)
        if lease is None:
            time.sleep(0.02)
            continue
        if lease['id'] == target_id:
            return lease
        try:
            complete(lease, 'done')
        except Exception:
            preheld.append(lease)  # 极端情况下留给收尾统一处置
    raise RuntimeError(f'等待领取到接收号 #{target_id} 超时')


def withdraw_acceptance(run):
    started = time.monotonic()
    report = {'run': run, 'band': BAND, 'candidates': CANDIDATES,
              'writers': WRITERS, 'claimers': CLAIMERS}

    # ---- 1. 区间外（下方）同发布者请求：接收号在闭合区间之前 -------------
    # 先领取并持有它们的长租约，使它们在竞争期间保持“已承接但不在撤回范围”。
    low_ids = []
    low_leases = []
    preheld = []
    for index in range(2):
        receipt = call('intake', {'sender': run, 'key': f'outside-low-{index}',
                                  'band': BAND, 'item': f'wrong-dict-low-{index}'})[0]
        low_ids.append(receipt['id'])
        low_leases.append(claim_target(receipt['id'], 15_000, preheld))

    # ---- 2. 曾由旧线领取、随后过期的请求（先于切流，短租约） -------------
    old_receipt = call('intake', {'sender': run, 'key': 'old-line-expired',
                                  'band': BAND, 'item': 'old-wrong-dict-expired'})[0]
    old_id = old_receipt['id']
    old_lease = claim_target(old_id, 100, preheld)
    if old_lease['attempt'] != 1:
        raise RuntimeError(f'旧线样本应是第一次尝试，实际 {old_lease["attempt"]}')
    until(lambda: job_detail(old_id)['lease_live'] is False)
    old_line = {'pool': old_lease['pool'], 'epoch': old_lease['epoch'],
                'attempt': old_lease['attempt'], 'token_prefix': old_lease['token'][:8]}

    # ---- 3. 切流：固定前缀、候选核对、确认切换（方向随当前归属） ----------
    route_before = route_now()
    ticket = next_crossing(BAND)
    transfer = activate(ticket)
    route_after = route_now()
    if route_after['pool'] != ticket['target'] or route_after['epoch'] != ticket['epoch'] + 1:
        raise RuntimeError(f'切流后归属异常: before={route_before} ticket={ticket} after={route_after}')
    crossing = {'transfer_id': ticket['id'], 'origin': ticket['origin'],
                'target': ticket['target'], 'epoch': ticket['epoch'],
                'fence': ticket['fence'], 'activated': transfer['activated'],
                'route_after': route_after}

    # ---- 4. 四路并发登记 64 条候选，并交错其他发布者请求 ------------------
    candidate_ids = [None] * CANDIDATES
    other_records = []
    write_errors = []
    other_lock = Lock()

    def writer(worker):
        try:
            for index in range(CANDIDATES // WRITERS):
                global_index = worker * (CANDIDATES // WRITERS) + index
                # 每路在第 8、16 条候选之前插入两条其他发布者请求，共 8 条；
                # 先于本路同序号候选落盘，保证其接收号严格位于区间 [old_id, hi] 内。
                if index in (7, 15):
                    with other_lock:
                        other_number = len(other_records)
                        other_sender = f'other-a-{run}' if other_number % 2 == 0 else f'other-b-{run}'
                        other_key = f'other-{other_number:02d}'
                        other_receipt = call('intake', {'sender': other_sender, 'key': other_key,
                                                        'band': BAND,
                                                        'item': f'other-dict-{other_number:02d}'})[0]
                        other_records.append({'seq': other_receipt['id'], 'sender': other_sender,
                                              'key': other_key})
                key = f'c{worker}-{index}'
                payload = {'sender': run, 'key': key, 'band': BAND,
                           'item': f'wrong-dict-{global_index:02d}-{key}'}
                receipt = call('intake', payload)[0]
                if receipt.get('replay') or not isinstance(receipt.get('id'), int):
                    raise RuntimeError(f'候选首发异常: {receipt}')
                candidate_ids[global_index] = receipt['id']
                duplicate = call('intake', payload)[0]
                if duplicate != {'id': receipt['id'], 'replay': True}:
                    raise RuntimeError(f'候选重投未返回原回执: {duplicate}')
        except Exception as error:  # 线程内记录，主线程统一裁决
            write_errors.append(repr(error))

    with ThreadPoolExecutor(max_workers=WRITERS) as pool:
        list(pool.map(writer, range(WRITERS)))
    if write_errors:
        raise RuntimeError(f'四路发布出错: {write_errors}')
    if any(seq is None for seq in candidate_ids) or len(set(candidate_ids)) != CANDIDATES:
        raise RuntimeError(f'64 条候选接收号不完整或重复: {candidate_ids}')
    if len(other_records) != OTHER_PUBLISHER_JOBS:
        raise RuntimeError(f'交错的其他发布者请求数量异常: {len(other_records)}')

    # ---- 5. 区间外（上方）同发布者新请求：接收号大于区间上界 -------------
    high_ids = []
    for index in range(2):
        receipt = call('intake', {'sender': run, 'key': f'outside-high-{index}',
                                  'band': BAND, 'item': f'wrong-dict-high-{index}'})[0]
        high_ids.append(receipt['id'])

    setup_head = call('state')[0]['head']
    wait_heads(setup_head)
    paired()  # 两卷先追平到竞争前的同一前缀

    lo = old_id
    hi = max(candidate_ids)
    scope_ids = set(candidate_ids) | {old_id}
    if not all(lo < record['seq'] < hi for record in other_records):
        raise RuntimeError('交错的其他发布者请求未全部落在闭合区间数值内')
    if not all(seq < lo for seq in low_ids) or not all(seq > hi for seq in high_ids):
        raise RuntimeError('区间外请求的接收号布局错误')

    # ---- 6. 四路领取与同一次撤回真实竞争 --------------------------------
    collected = []
    collect_lock = Lock()
    stop = Event()
    claim_errors = []

    def claimer(worker):
        try:
            while not stop.is_set():
                lease = claim(BAND, CLAIM_LEASE_MS)
                if lease:
                    with collect_lock:
                        collected.append({'worker': worker, **lease})
                    time.sleep(0.035)  # 处理进程节奏：保持竞争真实但不瞬间排空
                else:
                    time.sleep(0.008)
        except Exception as error:
            claim_errors.append(f'worker-{worker}: {error!r}')

    claim_threads = [Thread(target=claimer, args=(worker,), daemon=True)
                     for worker in range(CLAIMERS)]
    for thread in claim_threads:
        thread.start()
    # 自适应起跑：等区间最前的旧线过期样本被某路领取（其提交已先成立），
    # 随即发出撤回；这保证两种裁决在同一次回执中都被真实观察到。
    ramp_deadline = time.monotonic() + 1.5
    while time.monotonic() < ramp_deadline:
        if any(entry['id'] == old_id for entry in collected):
            break
        time.sleep(0.005)

    withdrawal_key = f'wd-{run}'
    withdrawal_payload = {'sender': run, 'band': BAND, 'from': lo, 'to': hi,
                          'key': withdrawal_key, 'reason': '前一批请求用错字典，撤回未被承接部分'}
    receipt, withdraw_ms = call('withdrawals', withdrawal_payload)
    stop.set()
    for thread in claim_threads:
        thread.join(timeout=3)
    if claim_errors:
        raise RuntimeError(f'四路领取线程出错: {claim_errors}')

    if withdraw_ms > WITHDRAW_LATENCY_LIMIT_MS:
        raise RuntimeError(f'撤回完整回执耗时 {withdraw_ms:.1f}ms 超过 500ms')
    items = receipt['items']
    by_seq = {item['seq']: item for item in items}
    if len(items) != len(scope_ids) or set(by_seq) != scope_ids:
        raise RuntimeError(f'撤回回执未覆盖全部范围裁决: 回执 {len(items)} 条')
    if receipt['summary'] != {'scope': len(scope_ids),
                              'withdrawn': sum(i['verdict'] == 'withdrawn' for i in items),
                              'kept': sum(i['verdict'] == 'kept' for i in items)}:
        raise RuntimeError('撤回汇总计数与逐条裁决不一致')
    verdict_counts = {'withdrawn': 0, 'kept': 0}
    reason_counts = {}
    for item in items:
        verdict_counts[item['verdict']] += 1
        reason_counts[item['reason']] = reason_counts.get(item['reason'], 0) + 1
    if verdict_counts['withdrawn'] < 1 or verdict_counts['kept'] < 1:
        raise RuntimeError(f'竞争未同时产生两种可说明裁决: {verdict_counts}')

    # ---- 7. 旧线过期凭据被拒，新凭据/结果权不受撤回影响 -------------------
    old_token_reject = complete(old_lease, 'done', status=409)['code']
    if old_token_reject != 'lease_elapsed':
        raise RuntimeError(f'旧线过期凭据应被拒绝，实际 {old_token_reject}')

    # 逐条核对任务详情与撤回裁决一致
    for seq, item in by_seq.items():
        detail = job_detail(seq)
        job = detail['job']
        withdrawal_marks = [w['verdict'] for w in detail['withdrawals']]
        if item['verdict'] == 'withdrawn':
            if job['state'] != 'withdrawn' or job['attempt'] != 0 or detail['claimable']:
                raise RuntimeError(f'#{seq} 撤回成立但状态异常: {job["state"]} attempt={job["attempt"]}')
            if 'withdrawn' not in withdrawal_marks:
                raise RuntimeError(f'#{seq} 任务详情缺少撤回标记')
        elif job['state'] == 'withdrawn':
            raise RuntimeError(f'#{seq} 裁决保留但任务被置为 withdrawn')

    # 领取先成立的任务：用各自原凭据提交结果，必须全部成功且只生效一次。
    # 合并四路竞争领取、设置阶段持有的区间外租约与导航时遇到的前置租约。
    held = {}
    for entry in collected:
        held.setdefault(entry['id'], entry)
    for lease in (*low_leases, *preheld):
        held.setdefault(lease['id'], lease)
    held_settlements = []
    for seq, lease in sorted(held.items()):
        settled = complete(lease, 'done')
        held_settlements.append({'seq': seq, 'event': settled['event'],
                                 'pool': settled['pool'], 'epoch': settled['epoch']})
        replay = complete(lease, 'done')
        if not replay['replay'] or replay['event'] != settled['event']:
            raise RuntimeError(f'#{seq} 原凭据结果重投未返回同一回执')

    # ---- 8. 回执重发：同键 POST、按 id GET、动作别名、异键冲突 ------------
    resent, resent_ms = call('withdrawals', withdrawal_payload)
    if not resent['replay'] or resent['id'] != receipt['id']:
        raise RuntimeError('同键撤回重发未返回原回执')
    if [(i['seq'], i['verdict'], i['reason']) for i in resent['items']] != \
       [(i['seq'], i['verdict'], i['reason']) for i in items]:
        raise RuntimeError('重发回执的逐条裁决与原回执不一致')
    fetched, _ = call(f"withdrawals/{receipt['id']}")
    if fetched['id'] != receipt['id'] or fetched['items'] != items or fetched['replay'] is not False:
        raise RuntimeError('GET 撤回回执与原回执不一致')
    aliased, _ = call('withdraw', withdrawal_payload)
    if not aliased['replay'] or aliased['id'] != receipt['id']:
        raise RuntimeError('动作别名 /api/withdraw 未命中同一撤回回执')
    conflict = call('withdrawals', {**withdrawal_payload, 'to': hi + 1}, status=409)[0]
    if conflict.get('code') != 'withdrawal_conflict':
        raise RuntimeError(f'同键不同区间应冲突，实际 {conflict}')

    # ---- 9. 排空条带中其余可领工作（其他发布者/区间外/漏网样本） -----------
    drained = []
    drain_deadline = time.monotonic() + 12
    while time.monotonic() < drain_deadline:
        lease = claim(BAND, 5000)
        if not lease:
            break
        settled = complete(lease, 'done')
        drained.append({'seq': lease['id'], 'event': settled['event']})

    # 三类交错样本逐一保留原有处理资格并到达终态
    def final_state(seq):
        return job_detail(seq)['job']['state']

    other_outcomes = [{'seq': record['seq'], 'sender': record['sender'],
                        'state': final_state(record['seq'])} for record in other_records]
    low_outcomes = [{'seq': seq, 'state': final_state(seq)} for seq in low_ids]
    high_outcomes = [{'seq': seq, 'state': final_state(seq)} for seq in high_ids]
    if any(row['state'] != 'done' for row in other_outcomes + low_outcomes + high_outcomes):
        raise RuntimeError('交错的其他发布者/区间外请求未全部保留处理资格并完成')

    old_detail = job_detail(old_id)
    old_attempt_row = next(a for a in old_detail['attempts'] if a['attempt'] == old_lease['attempt'])
    if old_detail['job']['state'] != 'done' or old_attempt_row['outcome'] is not None \
            or old_attempt_row['pool'] != old_line['pool'] \
            or old_attempt_row['epoch'] != old_line['epoch']:
        raise RuntimeError(f'旧线过期样本的历史与终态异常: {old_detail}')

    # ---- 10. 两个卷追平，逐项核对撤回裁决 -------------------------------
    replicas = wait_replica_receipt(receipt['id'])
    volume_checks = {}
    for pool in POOL_URLS:
        copy_receipt = pool_get(pool, f"/withdrawals/{receipt['id']}")
        copy_map = {row['seq']: (row['verdict'], row['reason']) for row in copy_receipt['items']}
        mismatches = [seq for seq in sorted(scope_ids)
                      if copy_map.get(seq) != (by_seq[seq]['verdict'], by_seq[seq]['reason'])]
        volume_checks[pool] = {'volume': copy_receipt['volume'], 'head': copy_receipt['head'],
                              'item_count': len(copy_receipt['items']),
                              'matched_items': len(scope_ids) - len(mismatches),
                              'mismatches': mismatches}
        if mismatches or len(copy_receipt['items']) != len(scope_ids):
            raise RuntimeError(f'镜像 {pool} 逐项核对失败: {mismatches[:5]}')

    reconcile = paired()

    # ---- 11. 反向切流，确认撤回数据跨越切换仍可查 ------------------------
    back_ticket = next_crossing(BAND)
    back_transfer = activate(back_ticket)
    final_route = route_now()
    if final_route['pool'] != route_before['pool']:
        raise RuntimeError('反向切流未回到最初线路')
    reconcile_final = paired()

    candidate_fates = [{'seq': candidate_ids[g], 'index': g,
                        'verdict': by_seq[candidate_ids[g]]['verdict'],
                        'reason': by_seq[candidate_ids[g]]['reason'],
                        'state': job_detail(candidate_ids[g])['job']['state']}
                       for g in range(CANDIDATES)]
    candidate_verdict_counts = {'withdrawn': 0, 'kept': 0}
    for fate in candidate_fates:
        candidate_verdict_counts[fate['verdict']] += 1
        if fate['verdict'] == 'withdrawn' and fate['state'] != 'withdrawn':
            raise RuntimeError('候选终态与裁决不符')

    report.update({
        'elapsed_total_ms': round((time.monotonic() - started) * 1000, 1),
        'range': {'from': lo, 'to': hi, 'scope_items': len(scope_ids)},
        'withdrawal': {'id': receipt['id'], 'key': withdrawal_key,
                       'latency_ms': round(withdraw_ms, 2),
                       'resent_latency_ms': round(resent_ms, 2),
                       'journal_seq': receipt['journal'],
                       'summary': receipt['summary']},
        'verdicts': verdict_counts,
        'reason_counts': reason_counts,
        'candidate_verdicts': candidate_verdict_counts,
        'race': {'claim_threads': CLAIMERS, 'collected_leases': len(collected),
                 'distinct_held_jobs': len(held),
                 'scope_claim_wins': verdict_counts['kept']},
        'old_line_expired': {'setup': old_line, 'old_token_settle': old_token_reject,
                             'final_state': old_detail['job']['state'],
                             'attempts': [{'attempt': a['attempt'], 'pool': a['pool'],
                                           'epoch': a['epoch'], 'outcome': a['outcome']}
                                          for a in old_detail['attempts']]},
        'interleaved': {'other_publishers': other_outcomes,
                        'outside_low': low_outcomes, 'outside_high': high_outcomes},
        'receipt_resend': {'same_key_replay': resent['replay'], 'get_matches': True,
                           'alias_matches': aliased['id'] == receipt['id'],
                           'conflict_code': conflict['code']},
        'crossing_forward': crossing,
        'crossing_reverse': {'id': back_ticket['id'], 'origin': back_ticket['origin'],
                             'target': back_ticket['target'], 'epoch': back_ticket['epoch'],
                             'activated': back_transfer['activated'],
                             'final_route': final_route},
        'held_settlements': len(held_settlements),
        'drained_after_race': drained,
        'mirror_item_check': volume_checks,
        'reconcile': {'fence': reconcile_final['fence'], 'digest': reconcile_final['digest'],
                      'accepted': reconcile_final['accepted'], 'finished': reconcile_final['finished'],
                      'withdrawn': reconcile_final.get('withdrawn'),
                      'pools': [{'pool': p['pool'], 'matched': p['matched'], 'head': p['head'],
                                 'volume': p.get('volume')} for p in reconcile_final['pools']]},
        'replicas_endpoint': [{'pool': p['pool'], 'status': p['status']} for p in replicas['pools']],
        'candidate_fates': candidate_fates,
    })
    return report


if __name__ == '__main__':
    import argparse
    import json
    import uuid

    parser = argparse.ArgumentParser(description='汐签撤回区间真实竞争验收')
    parser.add_argument('--run', default='drill-' + uuid.uuid4().hex[:12])
    args = parser.parse_args()
    print(json.dumps({'workflow': 'withdraw', 'result': withdraw_acceptance(args.run)},
                     ensure_ascii=False))
