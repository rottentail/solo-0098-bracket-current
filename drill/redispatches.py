import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

from .client import call
from .crossings import activate, next_crossing, paired
from .tasks import complete, expect_lease, intake


def wait_lease(band, position):
    return expect_lease(band, position)


def fail_job(band, run, name):
    position = intake(run, name, band)[0]['id']
    complete(wait_lease(band, position), 'failed')
    return position


def redispatch(op, origin, item, status=200):
    payload, _latency = call('redispatch', {'op': op, 'id': str(origin), 'item': item}, status)
    return payload


def lineage(run):
    band = 'shelf'
    root = fail_job(band, run, 'root')
    op = f'{run}-op-1'
    derived = redispatch(op, root, f'index-{run}-fixed')
    # 两个值守窗口同时用同一操作号重派同一失败记录：幂等，只派生一条
    barrier = Barrier(2)

    def race():
        barrier.wait()
        return redispatch(op, root, f'index-{run}-fixed')

    with ThreadPoolExecutor(max_workers=2) as workers:
        replies = list(workers.map(lambda _: race(), range(2)))
    assert all(reply['replay'] for reply in replies), replies
    assert {reply['id'] for reply in replies} == {derived['id']}

    # 首批完成后，同号改变内容必须冲突，回执仍指向原派生请求
    complete(wait_lease(band, derived['id']))
    tampered = redispatch(op, root, f'index-{run}-tampered', 409)
    assert tampered['code'] == 'op_conflict' and tampered['id'] == derived['id']

    # 同号换一条失败记录也冲突
    other = fail_job(band, run, 'other')
    assert redispatch(op, other, f'index-{run}-other', 409)['code'] == 'op_conflict'

    # 派生请求被再次终止后可单独重派，祖先链一直可查
    child_origin = fail_job(band, run, 'chain')
    op2 = f'{run}-op-2'
    child = redispatch(op2, child_origin, f'index-{run}-child')
    complete(wait_lease(band, child['id']), 'failed')
    op3 = f'{run}-op-3'
    grand = redispatch(op3, child['id'], f'index-{run}-grand')
    complete(wait_lease(band, grand['id']))
    view = call(f'job/{grand["id"]}')[0]
    assert view['lineage']['root'] == child_origin
    assert [a['id'] for a in view['lineage']['ancestors']] == [child_origin, child['id']]
    return {'root': root, 'derived': derived['id'], 'grandchild': grand['id'],
            'conflict': tampered['code'], 'lineage': view['lineage']}


def replay_load(run):
    band = 'silt'
    root = fail_job(band, run, 'hot-root')
    op = f'{run}-hot-op'
    latencies = []
    start = time.monotonic_ns()
    first = redispatch(op, root, f'index-{run}-hot')
    latencies.append((time.monotonic_ns() - start) / 1e6)
    assert not first['replay']

    # 32 次同号重投分布在切流前后
    ticket = next_crossing(band)
    transfer = activate(ticket)
    for index in range(32):
        start = time.monotonic_ns()
        reply = redispatch(op, root, f'index-{run}-hot')
        latencies.append((time.monotonic_ns() - start) / 1e6)
        assert reply['replay'] and reply['id'] == first['id']
    ordered = sorted(latencies)
    p95 = ordered[round(.95 * len(ordered)) - 1]
    assert p95 <= 250, f'重投 P95 {p95}ms 超过 250ms'

    # 切流后新租约走新线路，该操作始终只有一条派生请求
    lease = wait_lease(band, first['id'])
    assert lease['pool'] == ticket['target']
    complete(lease)
    root_view = call(f'job/{root}')[0]
    rows = [row for row in root_view['redispatches'] if row['op'] == op]
    assert len(rows) == 1 and rows[0]['derived'] == first['id']
    mirrors = paired()
    return {'op': op, 'responses': len(latencies), 'p95_ms': round(p95, 2),
            'max_ms': round(max(latencies), 2), 'crossing': transfer,
            'derived_once': first['id'], 'mirrors': mirrors}


def redispatch_workflow(run):
    chain = lineage(run)
    hot = replay_load(run)
    return {'lineage': chain, 'replay': hot}
