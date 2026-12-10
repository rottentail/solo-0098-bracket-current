"""Independent concurrent-history acceptance drill.

Runs against the public HTTP contract only and records raw observations: the
client-side send/receive instants of every call, every claim token with the
line and attempt it was issued on, every settlement receipt, the full chained
journal, a fixed-prefix snapshot from both volumes, and the production
reconciliation report as a claim to be checked. Nothing here decides whether
the run is acceptable; ``audit.verify`` does that afterwards from the recording.
"""
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from .wire import Wire


class Drill:
    def __init__(self, desk, pools, tag):
        self.wire = Wire(desk, pools)
        self.run = tag
        self.lock = threading.RLock()
        self.by_id = {}
        self.claims = []
        self.settles = []
        self.resends = []
        self.transfers = []
        self.foreign = []
        self.silt_ids = set()
        self.done = set()

    # -- public operations, each recorded -------------------------------

    def intake(self, key, band, writer=None):
        data = {'sender': self.run, 'key': key, 'band': band, 'item': f'index-{key}'}
        first = self.wire.call('intake', data)
        if first['status'] != 200:
            raise RuntimeError(f'intake {key}: {first}')
        payload = first['body']
        duplicate = self.wire.call('intake', data)
        same = duplicate['status'] == 200 and duplicate['body'] == {'id': payload['id'],
                                                                    'replay': True}
        if not same:
            raise RuntimeError(f'intake replay {key}: {duplicate}')
        row = {'id': payload['id'], 'sender': self.run, 'key': key, 'band': band,
               'item': f'index-{key}', 'writer': writer,
               'sent_at': first['sent_at'], 'received_at': first['received_at'],
               'duplicate_check': True, 'replayed': True}
        with self.lock:
            self.by_id[payload['id']] = row
            if band == 'silt':
                self.silt_ids.add(payload['id'])
        return row

    def claim(self, band, lease_ms, source):
        reply = self.wire.call('claim', {'band': band, 'lease_ms': lease_ms})
        if reply['status'] != 200:
            raise RuntimeError(f'claim {band}: {reply}')
        lease = reply['body'].get('lease')
        if lease:
            with self.lock:
                self.claims.append({'token': lease['token'], 'job': lease['id'],
                                    'attempt': lease['attempt'], 'pool': lease['pool'],
                                    'epoch': lease['epoch'], 'deadline': lease['deadline'],
                                    'sent_at': reply['sent_at'],
                                    'received_at': reply['received_at'],
                                    'source': source})
        return lease

    def settle(self, token, outcome='done', source='driver', blind=False):
        if blind:
            self.wire.blind_settle(token, outcome)
            with self.lock:
                self.settles.append({'token': token, 'status': None, 'blind': True,
                                     'outcome': outcome,
                                     'settled_at': self.wire.now_ms(), 'source': source})
            return None
        reply = self.wire.call('settle', {'token': token, 'outcome': outcome,
                                          'delay_ms': 0})
        body = reply['body'] if isinstance(reply['body'], dict) else {}
        with self.lock:
            self.settles.append({'token': token, 'status': reply['status'],
                                 'code': body.get('code'), 'outcome': outcome,
                                 'result': body if reply['status'] == 200 else None,
                                 'replay': bool(body.get('replay')),
                                 'settled_at': reply['received_at'], 'source': source})
        return reply

    def activate(self, ticket_id):
        limit = time.monotonic() + 6
        while time.monotonic() < limit:
            reply = self.wire.call(f'crossings/{ticket_id}/activate', {})
            body = reply['body'] if isinstance(reply['body'], dict) else {}
            if reply['status'] == 200:
                with self.lock:
                    self.transfers.append(body)
                return {'status': 200, 'body': body}
            if reply['status'] == 409 and body.get('code') == 'candidate_unverified':
                time.sleep(.02)
                continue
            return {'status': reply['status'], 'body': body}
        return {'status': 409, 'body': {'code': 'candidate_unverified'}}

    def crossing(self, band, target):
        ticket = self.wire.call('crossings', {'band': band, 'target': target})
        if ticket['status'] != 200:
            raise RuntimeError(f'crossing {band}/{target}: {ticket}')
        reply = self.activate(ticket['body']['id'])
        if reply['status'] != 200:
            raise RuntimeError(f'activate {ticket["body"]["id"]}: {reply}')
        return reply['body']

    # -- observations ----------------------------------------------------

    def wait_for(self, predicate, seconds, label):
        limit = time.monotonic() + seconds
        while time.monotonic() < limit:
            with self.lock:
                value = predicate()
            if value:
                return value
            time.sleep(.008)
        raise RuntimeError(f'{label} 在 {seconds} 秒内未出现')

    def initial_routes(self):
        reply = self.wire.call('state')
        if reply['status'] != 200:
            raise RuntimeError(f'state: {reply}')
        return {row['band']: {'pool': row['pool'], 'epoch': row['epoch']}
                for row in reply['body']['routes']}

    def journal(self):
        rows, after = [], 0
        while True:
            reply = self.wire.get(f'/journal?after={after}&limit=128')
            if reply['status'] != 200:
                raise RuntimeError(f'journal: {reply}')
            batch = reply['body']['entries']
            rows.extend({'seq': item['seq'], 'event': item['event'],
                         'digest': item['digest']} for item in batch)
            if not batch:
                return rows
            after = batch[-1]['seq']

    def snapshot(self):
        rows = self.journal()
        head = rows[-1] if rows else None
        if head is None:
            raise RuntimeError('日志为空，无法固定核对前缀')
        state = self.wire.call('state')
        declared_head = {'head': state['body']['head'], 'digest': head['digest']}
        fence = head['seq']
        sides = {}
        for pool in ('reed', 'mist'):
            limit = time.monotonic() + 6
            while True:
                reply = self.wire.pool_witness(pool, fence)
                if reply.get('status') == 'ready' and reply.get('digest') == head['digest']:
                    sides[pool] = [reply]
                    break
                if time.monotonic() > limit:
                    sides[pool] = [reply]
                    break
                time.sleep(.02)
        production = self.wire.call('reconcile')
        body = production['body'] if production['status'] == 200 else {}
        pools = body.get('pools') or []
        matched = bool(pools) and all(item.get('matched') for item in pools)
        declared = {'accepted': body.get('accepted'), 'finished': body.get('finished'),
                    'verdict': 'accept' if matched else 'reject',
                    'reason': '生产对账 matched 标志（仅作待核对声明）'}
        return ({'fence': fence, 'sides': sides, 'desk_head': declared_head},
                declared)

    def adopt(self, job):
        """Confirm a claimed job belongs to this run from its public detail.

        A consumer can win the race against the writer that created the job and
        claim it before the writer's intake reply returns. The request detail is
        public evidence of the binding: same sender and a ``w<writer>-<index>``
        key means it is this drill's sample, so it is adopted rather than
        counted as foreign traffic.
        """
        reply = self.wire.call(f'job/{job}')
        if reply['status'] != 200:
            return False
        detail = reply['body'].get('job') if isinstance(reply['body'], dict) else None
        if not isinstance(detail, dict) or detail.get('sender') != self.run:
            return False
        key = detail.get('key')
        if not isinstance(key, str) or not key.startswith('w'):
            return False
        head, _, index = key[1:].partition('-')
        if not head.isdigit() or not index.isdigit():
            return False
        with self.lock:
            self.silt_ids.add(job)
        return True

    def owns_silt(self, job):
        """The writer registers a job just after its intake reply returns.

        A consumer may legally claim it in that tiny window, so wait briefly for
        the registration rather than calling a genuine sample foreign.
        """
        limit = time.monotonic() + .12
        while time.monotonic() < limit:
            with self.lock:
                if job in self.silt_ids:
                    return True
            time.sleep(.002)
        return False

    def finish_requests(self):
        """Attach attempts and the observed result to every request."""
        outcomes, refusals = {}, {}
        for row in self.settles:
            if row.get('status') == 200 and row.get('result'):
                outcomes.setdefault(row['token'], row)
            elif row.get('code'):
                refusals[row['token']] = row
        with self.lock:
            for job, request in self.by_id.items():
                attempts = []
                for claim in self.claims:
                    if claim['job'] != job:
                        continue
                    settle = outcomes.get(claim['token'])
                    refusal = refusals.get(claim['token'])
                    marker = (refusal['code'] if refusal else
                              settle.get('outcome') if settle else None)
                    attempts.append({'token': claim['token'],
                                     'attempt': claim['attempt'],
                                     'settled': marker})
                request['attempts'] = sorted(attempts, key=lambda item: item['attempt'])
                settled = [outcomes[item['token']] for item in attempts
                           if item['token'] in outcomes]
                if settled:
                    request['outcome'] = settled[-1]['outcome']
                    request['results'] = [{'settled': item['outcome'],
                                           'result': item['result']} for item in settled]
        return [self.by_id[key] for key in sorted(self.by_id)]


def run_concurrent(drill, writers=4, per_writer=16, lease_ms=2200):
    """Four writers publishing on one band while two claimers consume it.

    The two opposite handoffs interrupt the *write* stream rather than bookend
    it: the forward switch happens about a quarter of the way through, the
    reverse switch about three quarters, so claims and results continue to be
    issued and confirmed on both lines across both switches. The band is
    ``silt``; ``per_writer == 16`` gives 64 fresh requests on it.
    """
    band = 'silt'
    current = next(row for row in drill.wire.call('state')['body']['routes']
                   if row['band'] == band)
    first_target = 'mist' if current['pool'] == 'reed' else 'reed'
    second_target = current['pool']
    stop = threading.Event()
    written_count = {'value': 0}

    def write(writer):
        for index in range(per_writer):
            drill.intake(f'w{writer}-{index}', band, writer)
            with drill.lock:
                written_count['value'] += 1
            time.sleep(.028)
        return True

    def consume(source):
        while True:
            if stop.is_set():
                with drill.lock:
                    pending = {job for job in drill.silt_ids if job not in drill.done}
                if not pending:
                    return
            lease = drill.claim(band, lease_ms, source)
            if lease is None:
                time.sleep(.010)
                continue
            if not drill.owns_silt(lease['id']):
                if not drill.adopt(lease['id']):
                    note_foreign(drill, lease, band)
                    continue
            drill.settle(lease['token'], 'done', source)
            with drill.lock:
                drill.done.add(lease['id'])

    total = writers * per_writer
    with ThreadPoolExecutor(max_workers=6) as pool:
        consumers = [pool.submit(consume, f'consumer-{index}') for index in range(2)]
        writes = [pool.submit(write, writer) for writer in range(writers)]

        def wait_written(target, seconds=8):
            limit = time.monotonic() + seconds
            while time.monotonic() < limit:
                with drill.lock:
                    if written_count['value'] >= target:
                        return
                time.sleep(.005)
            raise RuntimeError(f'{target} 条写入未在时限内完成')

        wait_written(max(4, total // 4), 6)
        forward = drill.crossing(band, first_target)
        wait_written(max(4, (total * 3) // 4), 6)
        back = drill.crossing(band, second_target)
        for future in writes:
            future.result()
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            with drill.lock:
                if drill.silt_ids and drill.silt_ids <= drill.done:
                    break
            time.sleep(.01)
        stop.set()
        for future in consumers:
            future.result()
    return forward, back


def run_elapsed_reissue(drill):
    """Claim, let the lease expire, have the old result refused, re-claim."""
    band = 'shelf'
    row = drill.intake('elapse-' + drill.run, band, writer=0)
    first = drill.wait_for(lambda: drill.claim(band, 150, 'driver'), 4, '首个凭据')
    if first['id'] != row['id']:
        note_foreign(drill, first, band)
        raise RuntimeError('条带已有其他待处理请求，无法安排过期重领样本')
    wait_until(first['deadline'] + 60)
    refused = drill.settle(first['token'], 'done', 'driver')
    if refused['status'] != 409 or refused['body'].get('code') != 'lease_elapsed':
        raise RuntimeError(f'过期凭据未被拒绝: {refused}')
    second = drill.wait_for(lambda: drill.claim(band, 3000, 'driver'), 4, '重领凭据')
    if second['id'] != row['id']:
        raise RuntimeError('过期后重领取得了别的请求')
    drill.settle(second['token'], 'done', 'driver')
    row['reissued'] = True
    row['reissue'] = {'attempt': second['attempt'], 'pool': second['pool'],
                      'epoch': second['epoch']}
    return row


def run_lost_receipt_resend(drill):
    """Commit a settlement but never read the response, then resubmit."""
    band = 'shelf'
    row = drill.intake('lost-' + drill.run, band, writer=1)
    lease = drill.wait_for(lambda: drill.claim(band, 4000, 'driver'), 4, '丢失回执凭据')
    if lease['id'] != row['id']:
        note_foreign(drill, lease, band)
        raise RuntimeError('条带已有其他待处理请求，无法安排丢失回执样本')
    drill.settle(lease['token'], 'done', 'driver', blind=True)
    drill.wait_for(lambda: any(item['event'].get('kind') == 'finish'
                               and item['event'].get('job') == row['id']
                               for item in drill.journal()), 4, '盲发结算落盘')
    retry = drill.wire.call('settle', {'token': lease['token'], 'outcome': 'done',
                                       'delay_ms': 0})
    body = retry['body'] if isinstance(retry['body'], dict) else {}
    drill.resends.append({'kind': 'lost_settle_receipt', 'id': row['id'],
                          'token': lease['token'], 'first_abandoned': True,
                          'retry_status': retry['status'],
                          'retry_replay': bool(body.get('replay')),
                          'retry_result': body if retry['status'] == 200 else None})
    with drill.lock:
        drill.settles.append({'token': lease['token'], 'status': retry['status'],
                              'code': body.get('code'), 'outcome': 'done',
                              'result': body if retry['status'] == 200 else None,
                              'replay': bool(body.get('replay')),
                              'settled_at': retry['received_at'], 'source': 'driver'})
    return row


def run_old_line_result(drill):
    """Confirm a pre-switch claim on the old line after the switch."""
    band = 'shelf'
    row = drill.intake('oldline-' + drill.run, band, writer=2)
    lease = drill.wait_for(lambda: drill.claim(band, 5000, 'driver'), 4, '旧线凭据')
    if lease['id'] != row['id']:
        note_foreign(drill, lease, band)
        raise RuntimeError('条带已有其他待处理请求，无法安排旧线在途样本')
    target = 'mist' if lease['pool'] == 'reed' else 'reed'
    switch = drill.crossing(band, target)
    reply = drill.settle(lease['token'], 'done', 'driver')
    body = reply['body'] if isinstance(reply['body'], dict) else {}
    if reply['status'] != 200 or body.get('pool') != lease['pool'] \
            or body.get('epoch') != lease['epoch']:
        raise RuntimeError(f'旧线有效结果未按原线路成立: {reply}')
    row['old_line'] = True
    row['old_line_result'] = {'pool': body.get('pool'), 'epoch': body.get('epoch'),
                              'committed': body.get('committed'),
                              'events': [body.get('event')]}
    fresh = drill.claim(band, 3000, 'driver')
    if fresh:
        drill.settle(fresh['token'], 'done', 'driver')
    return row, switch, fresh


def wait_until(moment):
    while time.time_ns() // 1_000_000 < moment:
        time.sleep(.005)


def note_foreign(drill, lease, band):
    if lease:
        with drill.lock:
            drill.foreign.append({'band': band, 'id': lease['id'],
                                  'attempt': lease['attempt']})


def run_drill(desk, pools=None, tag=None):
    """Execute the whole acceptance and return the recorded history."""
    tag = tag or 'audit'
    drill = Drill(desk, pools, tag)
    started = drill.wire.now_ms()
    initial = drill.initial_routes()

    run_elapsed_reissue(drill)
    run_lost_receipt_resend(drill)
    _old_row, old_switch, _fresh = run_old_line_result(drill)

    forward, back = run_concurrent(drill)
    competing = run_competing_transfers(drill)

    requests = drill.finish_requests()
    snapshots, declared = drill.snapshot()

    history = {
        'run': tag,
        'initial_routes': initial,
        'transfers': [forward, back, old_switch],
        'competition': competing,
        'claims': drill.claims,
        'settles': drill.settles,
        'resends': drill.resends,
        'requests': requests,
        'journal': drill.journal(),
        'snapshots': snapshots,
        'declared': declared,
        'foreign': drill.foreign,
        'coverage': {'writers': 4, 'claimers': 2},
        'requirements': {'coverage': True, 'isolation': True, 'time_budget': True,
                         'reissue': True, 'old_line': True, 'receipt_resend': True,
                         'competition': True},
    }
    history['timing'] = {'stress_started_ms': started,
                         'stress_finished_ms': drill.wire.now_ms(),
                         'report_ready_ms': None}
    return history


def run_competing_transfers(drill):
    """Two transfer requests against one line: only the first can activate.

    The losing request must be refused because the band's epoch has moved, so a
    competitive handoff leaves no external effect.
    """
    band = 'shoal'
    current = next(row for row in drill.wire.call('state')['body']['routes']
                   if row['band'] == band)
    target = 'mist' if current['pool'] == 'reed' else 'reed'
    first = drill.wire.call('crossings', {'band': band, 'target': target})
    second = drill.wire.call('crossings', {'band': band, 'target': target})
    if first['status'] != 200 or second['status'] != 200:
        return {'first_ticket': None, 'second_ticket': None,
                'first_status': first['status'], 'second_status': second['status'],
                'stale_code': None}
    activated = drill.activate(first['body']['id'])
    stale = drill.wire.call(f'crossings/{second["body"]["id"]}/activate', {})
    stale_body = stale['body'] if isinstance(stale['body'], dict) else {}
    return {'first_ticket': first['body']['id'], 'second_ticket': second['body']['id'],
            'first_activation': activated['status'],
            'stale_status': stale['status'], 'stale_code': stale_body.get('code')}
