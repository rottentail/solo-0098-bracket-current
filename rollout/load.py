"""Throughput probe used by the rollout drill.

Four writers post new intake requests while two consumers claim and settle.
It measures first-attempt intake latency (P95) and records which issuance
epoch each completed job came from, so the report can show that work completed
across both sides without any job completing twice.
"""
import math
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from current.config import BANDS


class Load:
    def __init__(self, desk, band, writers=4, consumers=2, interval=.02, lease_ms=3000,
                 log=print):
        self.desk = desk
        self.band = band
        self.writers = writers
        self.consumers = consumers
        self.interval = interval
        self.lease_ms = lease_ms
        self.log = log
        self.stop = threading.Event()
        self.sent = []
        self.errors = []
        self.completed = []
        self.replays = 0
        self.consumed = 0
        self.lock = threading.Lock()
        self.threads = []

    def start(self):
        for _ in range(self.consumers):
            self.threads.append(threading.Thread(target=self._consume, daemon=True))
        for writer in range(self.writers):
            self.threads.append(threading.Thread(target=self._write, args=(writer,), daemon=True))
        for thread in self.threads:
            thread.start()

    def _write(self, writer):
        index = 0
        while not self.stop.is_set():
            key = f'load-{writer}-{index}'
            started = time.monotonic_ns()
            try:
                status, payload, elapsed = self.desk.post(
                    '/api/intake', {'sender':'load','key':key,'band':self.band,
                                    'item':f'index-{key}'}, timeout=3)
            except OSError as error:
                with self.lock:
                    self.errors.append({'key':key, 'error':str(error)})
                time.sleep(.05)
                continue
            if status != 200:
                with self.lock:
                    self.errors.append({'key':key, 'status':status, 'payload':payload})
                time.sleep(.05)
                continue
            with self.lock:
                self.sent.append({'id':payload['id'], 'latency':elapsed,
                                  'at':started // 1_000_000, 'replay':payload['replay']})
            index += 1
            time.sleep(self.interval)

    def _consume(self):
        while not self.stop.is_set():
            try:
                status, payload = self.desk.claim(self.band, self.lease_ms)
            except OSError:
                time.sleep(.05)
                continue
            if status != 200:
                time.sleep(.05)
                continue
            lease = payload.get('lease')
            if lease is None:
                time.sleep(.02)
                continue
            try:
                receipt_status, receipt, _ = self.desk.settle(lease['token'], 'done', timeout=3)
            except OSError:
                time.sleep(.05)
                continue
            with self.lock:
                self.consumed += 1
                if receipt_status == 200:
                    self.completed.append({'job':lease['id'], 'pool':lease['pool'],
                                           'epoch':lease['epoch'], 'attempt':lease['attempt'],
                                           'replay':receipt['replay']})

    def finish(self, drain_seconds=25):
        """Stop writers, then drain until nothing in this band is claimable."""
        self.stop.set()
        for thread in self.threads:
            thread.join(timeout=1)
        deadline = time.monotonic() + drain_seconds
        highest = max((row['id'] for row in self.sent), default=0)
        idle = 0
        while time.monotonic() < deadline:
            try:
                status, readiness = self.desk.check(self.band)
                status, payload = self.desk.claim(self.band, self.lease_ms)
            except OSError:
                time.sleep(.05)
                continue
            lease = payload.get('lease') if status == 200 else None
            if lease is None:
                caught_up = (status == 200 or readiness.get('issuer_ready')) and \
                    readiness.get('visible_through', 0) >= highest
                idle = idle + 1 if caught_up else 0
                if idle >= 5:
                    return
                time.sleep(.03)
                continue
            idle = 0
            try:
                status, receipt, _ = self.desk.settle(lease['token'], 'done', timeout=3)
            except OSError:
                continue
            if status == 200:
                with self.lock:
                    self.completed.append({'job':lease['id'], 'pool':lease['pool'],
                                           'epoch':lease['epoch'], 'attempt':lease['attempt'],
                                           'replay':receipt['replay']})

    def terminal(self):
        status, payload = self.desk.check(self.band)
        return status == 200 and not payload.get('claimable')

    def verify_terminal(self):
        """Ask the desk what happened to every sent job, not just our receipts."""
        ids = sorted({row['id'] for row in self.sent})
        with ThreadPoolExecutor(max_workers=16) as workers:
            return dict(zip(ids, workers.map(self._job_state, ids)))

    def _job_state(self, position):
        try:
            status, payload, _ = self.desk.get(f'/api/job/{position}', timeout=2)
        except OSError:
            return {'status':'unread', 'position':position}
        if status != 200:
            return {'status':'unread', 'position':position, 'code':payload.get('code')}
        job = payload['job']
        finals = [attempt for attempt in payload['attempts']
                  if attempt.get('outcome') in ('done', 'failed')]
        deferred = [attempt for attempt in payload['attempts']
                    if attempt.get('outcome') == 'defer']
        return {'status':job['state'], 'attempts':len(payload['attempts']),
                'final_results':len(finals), 'deferred':len(deferred),
                'outcome':finals[-1]['outcome'] if finals else None}

    def report(self):
        latencies = sorted(row['latency'] for row in self.sent)
        p95 = percentile(latencies, .95) if latencies else None
        distinct = {row['id'] for row in self.sent}
        completed = [row for row in self.completed if not row['replay']]
        duplicate = len(self.completed) - len(completed)
        terminal = self.verify_terminal()
        closed = [position for position, state in terminal.items()
                  if state.get('status') in ('done', 'failed')]
        mismatched = [position for position, state in terminal.items()
                      if state.get('status') in ('done', 'failed') and state.get('final_results') != 1]
        return {'band':self.band, 'first_intake':len(self.sent), 'distinct_ids':len(distinct),
                'replays_observed':sum(1 for row in self.sent if row['replay']),
                'intake_errors':self.errors,
                'p95_ms':p95, 'p50_ms':percentile(latencies, .5) if latencies else None,
                'max_ms':latencies[-1] if latencies else None,
                'completed':len(completed), 'replayed_results':duplicate,
                'pools':{pool:sum(row['pool'] == pool for row in completed)
                         for pool in ('reed', 'mist')},
                'epochs':{epoch:sum(row['epoch'] == epoch for row in completed)
                          for epoch in sorted({row['epoch'] for row in completed})},
                'one_result_per_job':len({row['job'] for row in completed}) == len(completed),
                'terminal':len(closed), 'unfinished':sorted(set(distinct) - set(closed))[:10],
                'jobs_without_single_result':mismatched[:10],
                'all_sent_completed':set(closed) == distinct,
                'confirmed_from_desk':True}


def percentile(samples, rank):
    if not samples:
        return None
    index = max(0, math.ceil(rank * len(samples)) - 1)
    return round(samples[index], 2)


def bands_cycle(count):
    return [BANDS[index % len(BANDS)] for index in range(count)]
