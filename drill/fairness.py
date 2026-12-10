import math
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from .client import call, until
from .crossings import activate, next_crossing, paired
from .tasks import complete, intake

BAND = 'silt'
ORDINARY_COUNT = 32
INTERMITTENT_REPAIRS = 16
WRITERS = 4
P95_LIMIT_MS = 200.0


def percentile(samples, rank):
    return round(sorted(samples)[math.ceil(rank * len(samples)) - 1], 2)


def claim_once(duration=12_000):
    """返回 (租约或 None, 毫秒耗时, 当前线路, 可见前缀)。"""
    response, elapsed = call('claim', {'band': BAND, 'lease_ms': duration})
    return response['lease'], elapsed, response['route'], response['visible_through']


def settle(lease, outcome='done', delay=0):
    return complete(lease, outcome, delay)


def wait_visible(job_id):
    """等到目标接收号进入入口日志（随后复制落盘由各领取响应的可核对前缀确认）。"""
    until(lambda: call('state')[0]['head'] >= job_id)


def verify_fairness(issues):
    """issues: (序号, 领取响应, 可见前缀) 的有效发放序列，换向前后连续计算。"""
    kinds = [each[1]['kind'] for each in issues]
    # 1) 任意连续五次有效发放至少含一项普通整理。
    for start in range(0, len(kinds) - 4):
        window = kinds[start:start + 5]
        assert 'ordinary' in window, f'连续五次补修插队，窗口起点 {start}: {window}'
    # 2) 补修进入当前线路可核对前缀、且成为同类排头后，至多再等四次有效发放。
    #    等待只从“排头”时刻起算；更早的补修尚未领走时，它还不是排头。
    #    可核对前缀一律以各领取响应里的 visible_through 为准，不把复制落盘前的发放算入等待。
    for position, (_, lease, _visible) in enumerate(issues):
        if lease['kind'] != 'repair':
            continue
        earlier = issues[:position]
        smaller_repairs = {each[1]['id'] for each in earlier
                           if each[1]['kind'] == 'repair' and each[1]['id'] < lease['id']}
        head_at = None
        for cursor, (_, earlier_lease, seen) in enumerate(earlier):
            taken_so_far = {each[1]['id'] for each in earlier[:cursor + 1]}
            # 自己已进入可核对前缀，且所有更早的补修都已在本次（含）之前发放。
            if seen >= lease['id'] and smaller_repairs.issubset(taken_so_far):
                head_at = cursor
                break
        if head_at is None:
            continue
        waited = position - head_at
        if waited > 4:
            context = [(each[1]['id'], each[1]['kind'], each[2]) for each in issues[head_at:position + 1]]
            raise AssertionError(f'补修 {lease["id"]} 排头后等待了 {waited} 次有效发放: {context}')


def run_fairness(run):
    # 一条领取后暂缓的补修：暂缓期间不得参与后续分配。先登记，保证它是最早的补修。
    held_receipt = intake(run, 'repair-held', BAND, kind='repair')[0]
    # 32 个已可领取的普通整理。
    ordinary = [intake(run, f'ord-{index}', BAND)[0] for index in range(ORDINARY_COUNT)]
    ordinary_ids = [receipt['id'] for receipt in ordinary]
    # 补修优先且是同类排头：即使普通整理接收号更早，第一次领取仍应取得该补修。
    wait_visible(held_receipt['id'])
    held_lease, _, _, held_visible = claim_once()
    assert held_lease and held_lease['id'] == held_receipt['id'], '补修应作为同类排头首先发放'
    assert held_visible >= held_receipt['id'], '补修尚未进入可核对前缀'
    settle(held_lease, 'defer', 25_000)
    # 一条在换向之前发出、跨过换向仍有效的旧线凭据，验证它不会被重复发放凑份额。
    # 此时可领取的只有 32 个普通整理，按最早接收号取走排头项并保持在途。
    anchor, _, _, _ = claim_once()
    assert anchor and anchor['kind'] == 'ordinary' and anchor['id'] in ordinary_ids
    anchor_pool = anchor['pool']

    started = Event()
    writers_done = Event()

    def write_repairs(writer):
        rows = []
        for index in range(INTERMITTENT_REPAIRS // WRITERS):
            key = f'repair-w{writer}-{index}'
            receipt, latency = intake(run, key, BAND, kind='repair')
            rows.append((receipt['id'], latency))
            started.set()
            time.sleep(.05)
        return rows

    issues = []            # (序号, 租约, 领取时可见前缀)
    claim_latencies = []   # 四路写入期间取到工作的领取耗时
    pools_seen = set()
    crossing = {'ticket': None, 'transfer': None}
    null_streak = 0

    def drain():
        nonlocal null_streak
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            lease, latency, route, visible = claim_once()
            if lease is None:
                null_streak += 1
                if writers_done.is_set() and null_streak >= 2:
                    return
                time.sleep(.03)
                continue
            null_streak = 0
            issues.append((len(issues) + 1, lease, visible))
            pools_seen.add(lease['pool'])
            if not writers_done.is_set():
                claim_latencies.append(latency)
            # 领取期间完成一次真实换向：普通项消耗过半后申请并确认。
            if crossing['ticket'] is None and len(issues) >= 12:
                crossing['ticket'] = next_crossing(BAND)
                time.sleep(.05)
                crossing['transfer'] = activate(crossing['ticket'])
            settle(lease)
        raise RuntimeError('公平性演练未在时限内排空')

    with ThreadPoolExecutor(max_workers=WRITERS + 1) as members:
        writes = [members.submit(write_repairs, writer) for writer in range(WRITERS)]
        consumer = members.submit(drain)
        if not started.wait(4):
            raise RuntimeError('未收到补修写入启动信号')
        repair_rows = [row for writer in writes for row in writer.result()]
        writers_done.set()
        consumer.result()

    repair_ids = [row[0] for row in repair_rows]
    taken_ids = [lease['id'] for _, lease, _ in issues]

    # 旧线在途凭据在整个领取窗口内没有被再次发放。
    assert anchor['id'] not in taken_ids, '旧线有效凭据被重复发放'
    assert len(taken_ids) == len(set(taken_ids)), '同一请求被重复发放'
    expected = (set(ordinary_ids) - {anchor['id']}) | set(repair_ids)
    assert set(taken_ids) == expected, '只应发放剩余普通项与间歇补修'
    assert held_receipt['id'] not in taken_ids, '暂缓中的补修参与了分配'
    verify_fairness(issues)

    # 真实换向且前后合在一起计算。
    transfer = crossing['transfer']
    assert transfer is not None and transfer['activated'] is not None
    assert pools_seen == {transfer['origin'], transfer['target']}, '换向前后都应有有效发放'
    assert anchor_pool == transfer['origin']
    before = sum(1 for _, lease, _ in issues if lease['epoch'] == transfer['epoch'])
    after = sum(1 for _, lease, _ in issues if lease['epoch'] == transfer['epoch'] + 1)
    assert before > 0 and after > 0, '换向前后都必须发生有效发放'

    # 旧线凭据在换向后仍可成功交付。
    anchor_result = settle(anchor)
    assert anchor_result['epoch'] == anchor['epoch'] and anchor_result['pool'] == anchor_pool

    # 暂缓结束后同一条补修可以重新领取并处置。
    def reclaim_held():
        lease, _, _, _ = claim_once()
        return lease if lease and lease['id'] == held_receipt['id'] else None
    fresh = until(reclaim_held, seconds=30)
    assert fresh['attempt'] == held_lease['attempt'] + 1
    held_close = settle(fresh, 'failed')

    p95 = percentile(claim_latencies, .95)
    assert p95 <= P95_LIMIT_MS, f'领取 P95 {p95}ms 超过 {P95_LIMIT_MS}ms'
    kinds_count = {'ordinary': 0, 'repair': 0}
    for _, lease, _ in issues:
        kinds_count[lease['kind']] += 1
    result = {'run': run, 'ordinary_ready': ORDINARY_COUNT,
              'intermittent_repairs': len(repair_ids), 'issues': kinds_count,
              'effective_claims': len(issues), 'claim_p95_ms': p95,
              'issues_per_epoch': {transfer['epoch']: before, transfer['epoch'] + 1: after},
              'deferred_repair_reclaimed': fresh['attempt'], 'deferred_close': held_close['event'],
              'old_line_receipt': anchor_result, 'crossing': transfer, 'mirrors': paired()}
    return result
