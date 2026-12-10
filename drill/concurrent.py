import math
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from .client import call, until
from .crossings import activate, next_crossing, paired
from .tasks import claim, complete, expect_lease, intake


def percentile(samples, rank):
    return round(sorted(samples)[math.ceil(rank * len(samples)) - 1], 2)


def exercise(run, count, interval):
    band = 'silt'
    anchor_id = intake(run, 'anchor', band)[0]['id']
    anchor = expect_lease(band, anchor_id, 13_000)
    writers_done = Event()
    started = Event()
    def write_batch(writer):
        result = []
        for index in range(count):
            key = f'w{writer}-{index}'
            sent = time.time_ns() // 1_000_000
            receipt, latency = intake(run, key, band)
            arrived = time.time_ns() // 1_000_000
            duplicate, _ = intake(run, key, band)
            assert not receipt['replay'] and duplicate == {'id':receipt['id'], 'replay':True}
            result.append((receipt['id'], sent, arrived, latency))
            started.set()
            time.sleep(interval)
        return result
    def consume():
        outcomes = []
        deadline = time.monotonic() + 16
        while time.monotonic() < deadline:
            lease = claim(band)
            if lease:
                outcomes.append(complete(lease))
            elif writers_done.is_set():
                return outcomes
            else:
                time.sleep(.014)
        raise RuntimeError('处理负载未在时限内结束')
    with ThreadPoolExecutor(max_workers=7) as members:
        writes = [members.submit(write_batch, writer) for writer in range(4)]
        consumers = [members.submit(consume) for _ in range(2)]
        if not started.wait(4):
            raise RuntimeError('未收到负载启动信号')
        time.sleep(.18)
        ticket = next_crossing(band)
        time.sleep(.10)
        transfer = activate(ticket)
        isolated = complete(anchor)
        rows = [row for writer in writes for row in writer.result()]
        paired()
        writers_done.set()
        outcomes = [row for consumer in consumers for row in consumer.result()]
    identifiers = {row[0] for row in rows}
    assert len(identifiers) == len(rows) == len(outcomes) and identifiers == {row['id'] for row in outcomes}
    before = sum(row[2] <= transfer['opened'] for row in rows)
    during = sum(row[1] <= transfer['activated'] and row[2] >= transfer['opened'] for row in rows)
    after = sum(row[1] > transfer['activated'] for row in rows)
    pool_set = {item['pool'] for item in outcomes}
    if not (min(before, during, after) > 0 and pool_set == {ticket['origin'], ticket['target']}):
        import sys
        print(f'CONC_DIAG boundary={before},{during},{after} pools={pool_set} '
              f'ticket={ticket["origin"]}->{ticket["target"]} opened={transfer["opened"]} '
              f'activated={transfer["activated"]} window={transfer["activated"]-transfer["opened"]} '
              f'across={ {p: sum(o["pool"]==p for o in outcomes) for p in pool_set} }',
              file=sys.stderr, flush=True)
    assert min(before, during, after) > 0 and pool_set == {ticket['origin'], ticket['target']}
    p95 = percentile([row[3] for row in rows], .95)
    assert p95 <= 200 and isolated['epoch'] == ticket['epoch']
    return {'run':run,'first_writes':len(rows),'first_errors':0,'replays':len(rows),
            'completed_once':len(outcomes), 'elapsed_boundary_counts':[before,during,after],
            'across_pools': {pool:sum(o['pool']==pool for o in outcomes) for pool in (ticket['origin'],ticket['target'])},
            'p95_ms':p95,'old_after_new':isolated,'crossing':transfer,'mirrors':paired()}
