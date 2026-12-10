"""Independent verdict over a recorded Bracket Current history.

Only the Python standard library is used. This module deliberately does not
import ``current`` and never treats the production ``/api/reconcile``
``matched`` flag as a decision input. The chained journal digest, the fixed
prefix, the two-side counts, claim windows, lease expiry, run coverage and
every request's attempt / line / result are recomputed here from the recorded
observations. Production self-reports are advisory evidence only.

The same recorded history always yields byte-identical output: no clocks and
no randomness, and every collection is sorted by sequence or identifier.

Statuses mean: ``pass`` (recomputed and agrees), ``fail`` (contradicts the
independent rule), ``undecided`` (the history lacks evidence either way).
"""
import hashlib
import json

START = '0' * 64
RANK = {'pass': 0, 'undecided': 1, 'fail': 2}
FOLLOWED = ('done', 'failed')
BUDGET_MS = 45_000
DECLARED = {'accept': 'pass', 'reject': 'fail'}


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


def extend(previous, text):
    return hashlib.sha256(bytes.fromhex(previous) + text.encode()).hexdigest()


def token_mark(token):
    return hashlib.sha256(('lease:' + str(token)).encode()).hexdigest()[:16]


def history_digest(history):
    """Digest of observations only; a prior replay annotation is excluded."""
    payload = {key: value for key, value in history.items() if key != 'replay'}
    return hashlib.sha256(canonical(payload).encode()).hexdigest()


def aggregate(statuses):
    return max(statuses, key=lambda status: RANK[status]) if statuses else 'pass'


def check(identifier, status, detail, evidence=None):
    item = {'id': identifier, 'status': status, 'detail': detail}
    if evidence is not None:
        item['evidence'] = evidence
    return item


# --------------------------------------------------------------------------
# journal: the chain rule is re-derived from the documented protocol
# --------------------------------------------------------------------------

def journal_view(history):
    rows = [row for row in (history.get('journal') or []) if isinstance(row, dict)]
    rows.sort(key=lambda row: row.get('seq') if type(row.get('seq')) is int else 2**63)
    entries, digests, problems = {}, {}, []
    previous, expected = START, 1
    counts = {'intake': 0, 'finish': 0}
    for row in rows:
        seq, event, observed = row.get('seq'), row.get('event'), row.get('digest')
        if type(seq) is not int or not isinstance(event, dict):
            problems.append({'reason': 'malformed_entry', 'seq': seq})
            continue
        if seq != expected:
            problems.append({'reason': 'sequence_gap', 'expected': expected, 'observed': seq})
        expected = seq + 1
        wanted = extend(previous, canonical(event))
        if observed != wanted:
            problems.append({'reason': 'digest_mismatch', 'seq': seq,
                             'expected': wanted, 'observed': observed})
        kind = event.get('kind')
        if kind not in counts:
            problems.append({'reason': 'unknown_event_kind', 'seq': seq, 'kind': kind})
        else:
            counts[kind] += 1
        entries[seq] = event
        digests[seq] = wanted
        previous = wanted
    head = max(entries) if entries else 0
    if not rows:
        status, detail = 'undecided', '历史没有日志条目，缺少可重算的前缀'
    elif problems:
        status, detail = 'fail', '日志位置或摘要按独立规则重算不一致'
    else:
        status, detail = 'pass', '日志位置与摘要按独立规则重算一致'
    return {'status': status, 'detail': detail, 'problems': problems,
            'entries': entries, 'digests': digests, 'counts': counts,
            'head': head, 'digest': digests.get(head, START)}


def digest_at(view, fence):
    return START if fence == 0 else view['digests'].get(fence)


def count_through(view, kind, fence):
    return sum(1 for seq, event in view['entries'].items()
               if seq <= fence and event.get('kind') == kind)


def intake_index(view):
    by_key, by_seq = {}, {}
    for seq, event in sorted(view['entries'].items()):
        if event.get('kind') == 'intake':
            by_key.setdefault((event.get('sender'), event.get('key')), []).append(seq)
            by_seq[seq] = event
    return by_key, by_seq


def finish_index(view):
    by_job = {}
    for seq, event in sorted(view['entries'].items()):
        if event.get('kind') == 'finish':
            by_job.setdefault(event.get('job'), []).append(
                {'seq': seq, 'digest': view['digests'].get(seq), 'event': event})
    return by_job


# --------------------------------------------------------------------------
# routes and transfers
# --------------------------------------------------------------------------

def initial_routes(history):
    raw = history.get('initial_routes') or {}
    result = {}
    for band, row in raw.items():
        if isinstance(row, dict) and isinstance(row.get('pool'), str) \
                and type(row.get('epoch')) is int:
            result[band] = {'pool': row['pool'], 'epoch': row['epoch']}
    return result


def transfer_rows(history):
    rows = [row for row in (history.get('transfers') or [])
            if isinstance(row, dict) and isinstance(row.get('band'), str)
            and isinstance(row.get('origin'), str) and isinstance(row.get('target'), str)
            and type(row.get('epoch')) is int
            and type(row.get('opened')) is int
            and type(row.get('activated')) is int]
    rows.sort(key=lambda row: (row['activated'], str(row.get('id'))))
    return rows


def route_states(initial, transfers, band, sent_at, received_at):
    """(pool, epoch) states a claim over [sent_at, received_at] may carry.

    A switch at ``A`` moves a band from ``(origin, epoch)`` to
    ``(target, epoch+1)``. The server issues inside the request window, so any
    state the line held during that window is legal. A claim issued strictly
    after the switch can no longer carry the old line; a claim issued strictly
    before it cannot carry the new one. A claim issued before the switch keeps
    its old line afterwards while its lease is unexpired.
    """
    base = initial.get(band)
    if not base or type(sent_at) is not int or type(received_at) is not int \
            or received_at < sent_at:
        return None
    acts = [row for row in transfers if row.get('band') == band]

    def state(moment):
        pool, epoch = base['pool'], base['epoch']
        for row in acts:
            if moment >= row['activated']:
                pool, epoch = row['target'], row['epoch'] + 1
        return (pool, epoch)

    states = {state(sent_at), state(received_at)}
    for row in acts:
        if sent_at <= row['activated'] <= received_at:
            states.add((row['origin'], row['epoch']))
            states.add((row['target'], row['epoch'] + 1))
    return states


def state_list(states):
    pairs = sorted(states or [], key=lambda item: (item[1], str(item[0])))
    return [{'pool': pool, 'epoch': epoch} for pool, epoch in pairs]


def claim_index(claims):
    found = {}
    for row in claims or []:
        if not isinstance(row, dict) or not isinstance(row.get('token'), str):
            continue
        if type(row.get('job')) is not int or type(row.get('attempt')) is not int:
            continue
        found[row['token']] = row
    return found


def identified(claim):
    """A claim carries enough to attribute a result: a line and an attempt."""
    return (isinstance(claim, dict) and isinstance(claim.get('pool'), str)
            and type(claim.get('epoch')) is int)


def claims_for(claim_map, job):
    def issued(row):
        value = row.get('sent_at')
        return value if type(value) is int else 0
    return sorted((row for row in claim_map.values() if row['job'] == job),
                  key=lambda row: (row['attempt'], issued(row)))


# --------------------------------------------------------------------------
# structural checks
# --------------------------------------------------------------------------

def journal_check(view, snapshots):
    if view['status'] != 'pass':
        return check('journal_chain', view['status'], view['detail'],
                     {'problems': view['problems']})
    evidence = {'head': view['head'], 'digest': view['digest'], 'counts': view['counts']}
    declared = snapshots.get('desk_head')
    if isinstance(declared, dict) and declared:
        if declared.get('head') == view['head'] and declared.get('digest') == view['digest']:
            return check('journal_chain', 'pass', view['detail'], evidence | {'declared': declared})
        return check('journal_chain', 'fail', '生产报告的日志头与独立重算不一致',
                     evidence | {'declared': declared})
    return check('journal_chain', 'pass', view['detail'], evidence)


def intake_check(view, requests):
    _, by_seq = intake_index(view)
    if not requests:
        return check('intake_first', 'undecided', '历史没有请求记录')
    missing = sorted(row.get('id') for row in requests
                     if type(row.get('id')) is not int or row['id'] not in by_seq)
    if missing:
        return check('intake_first', 'fail', '请求没有对应的接收日志条目',
                     {'missing': missing[:8], 'count': len(missing)})
    return check('intake_first', 'pass', '每个请求都有按位置的接收条目',
                 {'requests': len(requests), 'intake_entries': len(by_seq)})


def intake_replay_check(view, requests):
    by_key, _ = intake_index(view)
    duplicated = sorted(key for key, seqs in by_key.items() if len(seqs) > 1)
    if duplicated:
        return check('intake_replay', 'fail', '同一发布者键产生多条持久条目',
                     {'keys': [list(key) for key in duplicated[:8]]})
    if not requests:
        return check('intake_replay', 'undecided', '历史没有请求记录')
    broken = sorted(row.get('id') for row in requests
                    if row.get('duplicate_check') is not True)
    if broken:
        return check('intake_replay', 'fail', '重投请求未返回原接收号',
                     {'ids': broken[:8]})
    return check('intake_replay', 'pass', '同一发布者键只落一条条目，重投返回原接收号',
                 {'keys': len(by_key),
                  'replays': sum(1 for row in requests if row.get('replayed'))})


def mirror_check(view, snapshots):
    sides = snapshots.get('sides') if isinstance(snapshots.get('sides'), dict) else None
    if not sides:
        return check('mirror_prefix', 'undecided', '历史未记录双侧卷证明')
    fence = snapshots.get('fence')
    if type(fence) is not int:
        return check('mirror_prefix', 'undecided', '历史未固定核对前缀')
    wanted = digest_at(view, fence)
    evidence = {'fence': fence, 'digest': wanted,
                'accepted': count_through(view, 'intake', fence),
                'finished': count_through(view, 'finish', fence)}
    if wanted is None or fence > view['head']:
        return check('mirror_prefix', 'undecided', '固定前缀超出已记录日志范围', evidence)
    problems, volumes = [], {}
    for pool in sorted(sides):
        rows = [row for row in (sides.get(pool) or []) if isinstance(row, dict)]
        if not rows:
            problems.append({'pool': pool, 'reason': 'missing_witness'})
            continue
        volumes[pool] = sorted({row.get('volume') for row in rows
                                if isinstance(row.get('volume'), str)})
        if len(volumes[pool]) != 1:
            problems.append({'pool': pool, 'reason': 'volume_changed_within_snapshot'})
        for row in rows:
            if row.get('status') != 'ready':
                problems.append({'pool': pool, 'reason': 'not_ready', 'status': row.get('status')})
                continue
            if not isinstance(row.get('volume'), str) or not row['volume']:
                problems.append({'pool': pool, 'reason': 'missing_volume'})
            if row.get('fence') != fence:
                problems.append({'pool': pool, 'reason': 'fence_drift',
                                 'observed': row.get('fence')})
            if not isinstance(row.get('head'), int) or row['head'] < fence:
                problems.append({'pool': pool, 'reason': 'head_behind_fence',
                                 'observed': row.get('head')})
            if row.get('digest') != wanted:
                problems.append({'pool': pool, 'reason': 'digest_mismatch',
                                 'expected': wanted, 'observed': row.get('digest')})
            if row.get('accepted') != evidence['accepted']:
                problems.append({'pool': pool, 'reason': 'accepted_mismatch',
                                 'expected': evidence['accepted'],
                                 'observed': row.get('accepted')})
            if row.get('finished') != evidence['finished']:
                problems.append({'pool': pool, 'reason': 'finished_mismatch',
                                 'expected': evidence['finished'],
                                 'observed': row.get('finished')})
    if len(sides) < 2:
        problems.append({'reason': 'single_side'})
    if problems:
        return check('mirror_prefix', 'fail', '固定前缀、双侧摘要与计数未按独立重算对齐',
                     evidence | {'problems': problems})
    return check('mirror_prefix', 'pass', '双侧卷在同一固定前缀给出相同摘要与计数',
                 evidence | {'volumes': {pool: (volumes.get(pool) or [None])[0]
                                        for pool in sorted(sides)}})


# --------------------------------------------------------------------------
# attribution over claims
# --------------------------------------------------------------------------

def attribution_check(requests, claims, initial, transfers):
    if not requests:
        return check('attempt_line', 'undecided', '历史没有请求记录')
    claim_map = claim_index(claims)
    if not claim_map:
        return check('attempt_line', 'undecided', '历史未记录领取凭据')
    problems, gaps = [], []
    for row in requests:
        job = row.get('id')
        if type(job) is not int:
            problems.append({'id': job, 'reason': 'missing_id'})
            continue
        attempts = row.get('attempts')
        if not isinstance(attempts, list) or not attempts:
            gaps.append({'id': job, 'reason': 'no_attempt_record'})
            continue
        seen = set()
        for attempt in attempts:
            if not isinstance(attempt, dict):
                problems.append({'id': job, 'reason': 'malformed_attempt'})
                continue
            number = attempt.get('attempt')
            if type(number) is not int or number in seen:
                problems.append({'id': job, 'reason': 'attempt_number', 'attempt': number})
                continue
            seen.add(number)
            claim = claim_map.get(attempt.get('token'))
            if not claim:
                problems.append({'id': job, 'reason': 'token_not_claimed', 'attempt': number})
                continue
            if claim.get('job') != job or claim.get('attempt') != number:
                problems.append({'id': job, 'reason': 'attempt_owner_mismatch', 'attempt': number,
                                 'claim_job': claim.get('job'),
                                 'claim_attempt': claim.get('attempt')})
            states = route_states(initial, transfers, row.get('band'),
                                  claim.get('sent_at'), claim.get('received_at'))
            if states is None:
                gaps.append({'id': job, 'reason': 'claim_window_missing', 'attempt': number})
            elif (claim.get('pool'), claim.get('epoch')) not in states:
                problems.append({'id': job, 'reason': 'claim_line_not_current_at_issue',
                                 'attempt': number,
                                 'claim': {'pool': claim.get('pool'), 'epoch': claim.get('epoch')},
                                 'legal': state_list(states)})
            if attempt.get('pool', claim.get('pool')) != claim.get('pool') or \
                    attempt.get('epoch', claim.get('epoch')) != claim.get('epoch'):
                problems.append({'id': job, 'reason': 'reported_line_differs', 'attempt': number,
                                 'observed': {'pool': attempt.get('pool'),
                                              'epoch': attempt.get('epoch')},
                                 'claim': {'pool': claim.get('pool'),
                                           'epoch': claim.get('epoch')}})
        if seen and seen != set(range(1, max(seen) + 1)):
            problems.append({'id': job, 'reason': 'attempt_gap', 'seen': sorted(seen)})
    if problems:
        return check('attempt_line', 'fail', '请求的尝试或线路与领取记录不符',
                     {'problems': problems[:16], 'gaps': gaps[:8]})
    if gaps:
        return check('attempt_line', 'undecided', '尝试记录或领取时间窗不完整',
                     {'gaps': gaps[:16]})
    return check('attempt_line', 'pass', '每个尝试号可追溯到签发窗口内的线路与代次',
                 {'jobs': len(requests), 'claims': len(claim_map)})


def reissue_check(requests, claims, initial, transfers):
    claim_map = claim_index(claims)
    reissues = [row for row in (requests or []) if row.get('reissued')]
    if not reissues:
        return check('reissue_after_elapse', 'undecided', '历史未包含过期后重领的提交')
    problems, gaps = [], []
    for row in reissues:
        job = row.get('id')
        attempts = [item for item in (row.get('attempts') or [])
                    if isinstance(item, dict) and type(item.get('attempt')) is int]
        if len(attempts) < 2:
            gaps.append({'id': job, 'reason': 'no_second_attempt'})
            continue
        expired = [item for item in attempts if item.get('settled') == 'lease_elapsed']
        if not expired:
            gaps.append({'id': job, 'reason': 'no_expired_attempt_rejected'})
            continue
        marker = max(expired, key=lambda item: item['attempt'])
        successor = min((item for item in attempts if item['attempt'] > marker['attempt']),
                        key=lambda item: item['attempt'], default=None)
        if successor is None:
            gaps.append({'id': job, 'reason': 'no_reissue_after_expiry'})
            continue
        marker_claim = claim_map.get(marker.get('token'))
        successor_claim = claim_map.get(successor.get('token'))
        if not marker_claim or not successor_claim:
            gaps.append({'id': job, 'reason': 'reissue_claim_missing'})
            continue
        if not (isinstance(successor_claim.get('sent_at'), int)
                and isinstance(marker_claim.get('deadline'), int)):
            gaps.append({'id': job, 'reason': 'reissue_window_missing'})
        elif successor_claim['sent_at'] < marker_claim['deadline']:
            problems.append({'id': job, 'reason': 'reissue_before_expiry',
                             'deadline': marker_claim['deadline'],
                             'resent_at': successor_claim['sent_at']})
        if marker_claim.get('attempt') != marker['attempt'] \
                or successor_claim.get('attempt') != successor['attempt']:
            problems.append({'id': job, 'reason': 'reissue_token_mismatch'})
        target = row.get('reissue') if isinstance(row.get('reissue'), dict) else {}
        for field in ('attempt', 'pool', 'epoch'):
            if target.get(field) != successor_claim.get(field):
                problems.append({'id': job, 'reason': f'reissue_{field}_differs',
                                 'expected': successor_claim.get(field),
                                 'observed': target.get(field)})
        states = route_states(initial, transfers, row.get('band'),
                              successor_claim.get('sent_at'),
                              successor_claim.get('received_at'))
        if states is None:
            gaps.append({'id': job, 'reason': 'reissue_claim_window_missing'})
        elif (successor_claim.get('pool'), successor_claim.get('epoch')) not in states:
            problems.append({'id': job, 'reason': 'reissue_line_not_current_at_issue',
                             'legal': state_list(states)})
    if problems:
        return check('reissue_after_elapse', 'fail', '过期后重领未按新尝试与新线路成立',
                     {'problems': problems})
    if gaps:
        return check('reissue_after_elapse', 'undecided', '过期重领的证据不完整',
                     {'gaps': gaps})
    return check('reissue_after_elapse', 'pass', '过期凭据被拒后按新尝试重新签发',
                 {'jobs': [row.get('id') for row in reissues]})


def old_line_check(view, requests, claims, transfers):
    """A result confirmed on the old line after the switch is still legal."""
    claim_map = claim_index(claims)
    marked = [row for row in (requests or []) if row.get('old_line')]
    if not marked:
        return check('old_line_result', 'undecided', '历史未包含跨切换提交的旧线结果')
    problems, gaps = [], []
    for row in marked:
        job, band = row.get('id'), row.get('band')
        attempts = claims_for(claim_map, job)
        if not attempts:
            gaps.append({'id': job, 'reason': 'no_claim_record'})
            continue
        first = attempts[0]
        if not identified(first):
            gaps.append({'id': job, 'reason': 'claim_line_missing'})
            continue
        switches = [item for item in transfers if item.get('band') == band
                    and item.get('origin') == first.get('pool')]
        if not switches:
            problems.append({'id': job, 'reason': 'no_switch_from_issuing_line',
                             'pool': first.get('pool')})
            continue
        switch = switches[0]
        if not isinstance(first.get('sent_at'), int) or first['sent_at'] > switch['activated']:
            problems.append({'id': job, 'reason': 'claim_not_before_switch',
                             'sent_at': first.get('sent_at'),
                             'activated': switch['activated']})
            continue
        result = row.get('old_line_result') if isinstance(row.get('old_line_result'), dict) else {}
        committed = result.get('committed')
        if type(committed) is not int:
            problems.append({'id': job, 'reason': 'no_commit_time'})
            continue
        if committed < switch['activated']:
            problems.append({'id': job, 'reason': 'committed_before_switch',
                             'committed': committed, 'activated': switch['activated']})
        if isinstance(first.get('deadline'), int) and committed > first['deadline']:
            problems.append({'id': job, 'reason': 'committed_after_deadline',
                             'committed': committed, 'deadline': first['deadline']})
        if result.get('pool') != switch['origin'] or result.get('epoch') != switch['epoch']:
            problems.append({'id': job, 'reason': 'result_not_on_old_line',
                             'observed': {'pool': result.get('pool'),
                                          'epoch': result.get('epoch')},
                             'expected': {'pool': switch['origin'],
                                          'epoch': switch['epoch']}})
        records = [{'seq': item['seq'], 'digest': item['digest'],
                    'event': item['event']}
                   for item in (finish_index(view).get(job) or [])]
        if len(records) != 1:
            problems.append({'id': job, 'reason': 'finish_event_count',
                             'observed': len(records)})
        else:
            event = records[0]['event']
            if event.get('pool') != switch['origin'] or event.get('epoch') != switch['epoch'] \
                    or event.get('attempt') != first.get('attempt'):
                problems.append({'id': job, 'reason': 'finish_event_not_old_attempt',
                                 'observed': {'pool': event.get('pool'),
                                              'epoch': event.get('epoch'),
                                              'attempt': event.get('attempt')},
                                 'expected': {'pool': switch['origin'],
                                              'epoch': switch['epoch'],
                                              'attempt': first.get('attempt')}})
            if result.get('events') and result['events'] != [records[0]['seq']]:
                problems.append({'id': job, 'reason': 'reported_event_differs',
                                 'expected': [records[0]['seq']],
                                 'observed': result['events']})
    if problems:
        return check('old_line_result', 'fail', '切换后的旧线确认不满足仍合法条件',
                     {'problems': problems[:16]})
    if gaps:
        return check('old_line_result', 'undecided', '旧线结果的证据不完整',
                     {'gaps': gaps[:16]})
    return check('old_line_result', 'pass', '切换后旧线在租期内确认成功且归给原签发尝试',
                 {'jobs': [row.get('id') for row in marked]})


# --------------------------------------------------------------------------
# settlement, resend receipts and results
# --------------------------------------------------------------------------

def settle_check(view, requests, settle_rows, claims):
    if not requests:
        return check('settle_receipt', 'undecided', '历史没有请求记录')
    if not settle_rows:
        return check('settle_receipt', 'undecided', '历史未记录结算调用')
    claim_map = claim_index(claims)
    if not claim_map:
        return check('settle_receipt', 'undecided', '历史未记录领取凭据')
    finished = finish_index(view)
    problems, gaps = [], []
    for row in settle_rows:
        if not isinstance(row, dict):
            continue
        token = row.get('token')
        status = row.get('status')
        if row.get('blind') and status is None:
            continue          # the client never read this response; make no claim
        claim = claim_map.get(token)
        if status != 200:
            if row.get('code') not in ('lease_elapsed', 'outcome_conflict'):
                problems.append({'token': token, 'reason': 'unexpected_refusal',
                                 'status': status, 'code': row.get('code')})
            elif not claim:
                problems.append({'token': token, 'reason': 'refused_unknown_claim'})
            elif row.get('code') == 'lease_elapsed' \
                    and isinstance(row.get('settled_at'), int) \
                    and isinstance(claim.get('deadline'), int) \
                    and row['settled_at'] <= claim['deadline']:
                problems.append({'token': token, 'reason': 'refused_before_deadline',
                                 'deadline': claim['deadline'],
                                 'settled_at': row['settled_at']})
            continue
        if not claim:
            problems.append({'token': token, 'reason': 'settled_without_claim'})
            continue
        if not identified(claim):
            gaps.append({'token': token, 'reason': 'claim_line_missing'})
            continue
        result = row.get('result') if isinstance(row.get('result'), dict) else {}
        if result.get('id') != claim.get('job') or result.get('pool') != claim.get('pool') \
                or result.get('epoch') != claim.get('epoch'):
            problems.append({'token': token, 'reason': 'receipt_identity_differs',
                             'observed': {'id': result.get('id'), 'pool': result.get('pool'),
                                          'epoch': result.get('epoch')},
                             'claim': {'id': claim.get('job'), 'pool': claim.get('pool'),
                                       'epoch': claim.get('epoch')}})
        outcome = row.get('outcome') or result.get('outcome')
        committed = result.get('committed')
        if isinstance(committed, int) and isinstance(claim.get('deadline'), int) \
                and committed > claim['deadline'] and not row.get('replay'):
            problems.append({'token': token, 'reason': 'settled_after_deadline',
                             'deadline': claim['deadline'], 'committed': committed})
        if outcome == 'defer':
            if result.get('event') is not None:
                problems.append({'token': token, 'reason': 'defer_with_event'})
            continue
        if outcome not in FOLLOWED:
            problems.append({'token': token, 'reason': 'unknown_outcome', 'outcome': outcome})
            continue
        matched = [item for item in (finished.get(claim.get('job')) or [])
                   if item['seq'] == result.get('event')]
        if not matched:
            problems.append({'token': token, 'reason': 'finish_event_missing',
                             'event': result.get('event')})
            continue
        event = matched[0]['event']
        if event.get('outcome') != outcome:
            problems.append({'token': token, 'reason': 'finish_outcome_differs',
                             'event': result.get('event')})
        if event.get('attempt') != claim.get('attempt'):
            problems.append({'token': token, 'reason': 'finish_attempt_differs',
                             'event': result.get('event'),
                             'expected': claim.get('attempt'),
                             'observed': event.get('attempt')})
        if event.get('pool') != claim.get('pool') or event.get('epoch') != claim.get('epoch'):
            problems.append({'token': token, 'reason': 'finish_line_differs',
                             'event': result.get('event'),
                             'claim': {'pool': claim.get('pool'),
                                       'epoch': claim.get('epoch')},
                             'observed': {'pool': event.get('pool'),
                                          'epoch': event.get('epoch')}})
    if problems:
        return check('settle_receipt', 'fail', '结算回执与日志终止事件不一致',
                     {'problems': problems[:16]})
    if gaps:
        return check('settle_receipt', 'undecided', '结算回执归属证据不完整',
                     {'gaps': gaps[:16]})
    return check('settle_receipt', 'pass', '结算回执逐条对应领取凭据与终止事件',
                 {'settles': len(settle_rows), 'finishes': view['counts']['finish']})


def resend_check(view, resends, claims):
    rows = [row for row in (resends or []) if isinstance(row, dict)]
    if not rows:
        return check('receipt_replay', 'undecided', '历史未记录未取得回执后的重投')
    claim_map = claim_index(claims)
    finished = finish_index(view)
    problems, gaps = [], []
    for row in rows:
        if row.get('kind') != 'lost_settle_receipt':
            problems.append({'reason': 'unknown_resend_kind', 'kind': row.get('kind')})
            continue
        token, job = row.get('token'), row.get('id')
        claim = claim_map.get(token)
        if not claim:
            gaps.append({'id': job, 'reason': 'resend_claim_missing'})
            continue
        if row.get('first_abandoned') is not True:
            problems.append({'id': job, 'reason': 'first_call_was_not_blind'})
        if row.get('retry_status') != 200 or row.get('retry_replay') is not True:
            problems.append({'id': job, 'reason': 'retry_did_not_return_receipt',
                             'observed': {'status': row.get('retry_status'),
                                          'replay': row.get('retry_replay')}})
        result = row.get('retry_result') if isinstance(row.get('retry_result'), dict) else {}
        events = finished.get(claim.get('job')) or []
        if len(events) != 1:
            problems.append({'id': job, 'reason': 'finish_count',
                             'events': [item['seq'] for item in events]})
            continue
        if result.get('event') != events[0]['seq']:
            problems.append({'id': job, 'reason': 'retry_event_differs',
                             'expected': events[0]['seq'],
                             'observed': result.get('event')})
        event = events[0]['event']
        if event.get('attempt') != claim.get('attempt') \
                or event.get('pool') != claim.get('pool') \
                or event.get('epoch') != claim.get('epoch'):
            problems.append({'id': job, 'reason': 'retry_event_attribution_differs'})
    if problems:
        return check('receipt_replay', 'fail', '未取得回执的重投未收到原结果',
                     {'problems': problems[:16]})
    if gaps:
        return check('receipt_replay', 'undecided', '重投回执的证据不完整',
                     {'gaps': gaps[:16]})
    return check('receipt_replay', 'pass', '未取得回执的重投收到原凭据的同一结果',
                 {'count': len(rows)})


def result_check(view, requests):
    if not requests:
        return check('finished_once', 'undecided', '历史没有请求记录')
    finished = finish_index(view)
    problems, terminals = [], 0
    for row in requests:
        job = row.get('id')
        if type(job) is not int:
            continue
        events = finished.get(job) or []
        if len(events) > 1:
            problems.append({'id': job, 'reason': 'multiple_finishes',
                             'events': [item['seq'] for item in events]})
        if row.get('outcome'):
            terminals += 1
            if len(events) != 1:
                problems.append({'id': job, 'reason': 'reported_outcome_without_finish',
                                 'event_count': len(events)})
            elif events[0]['event'].get('outcome') != row['outcome']:
                problems.append({'id': job, 'reason': 'outcome_differs',
                                 'expected': row['outcome'],
                                 'observed': events[0]['event'].get('outcome')})
    if problems:
        return check('finished_once', 'fail', '终态与日志的终止事件不一一对应',
                     {'problems': problems[:16]})
    return check('finished_once', 'pass', '每个已完成的请求恰有一条终止事件',
                 {'finishes': view['counts']['finish'], 'terminals': terminals})


def totals_check(requests, declared):
    if not requests:
        return check('declared_totals', 'undecided', '历史没有请求记录可核对总数')
    wanted = {'accepted': len(requests),
              'finished': sum(1 for row in requests if row.get('outcome'))}
    if not isinstance(declared, dict) or declared.get('accepted') is None:
        return check('declared_totals', 'undecided', '历史未声明总数')
    problems = [{'field': field, 'declared': declared.get(field),
                 'observed': wanted[field]}
                for field in ('accepted', 'finished')
                if declared.get(field) != wanted[field]]
    if problems:
        return check('declared_totals', 'fail', '声明的接收或完成总数与逐请求重算不符',
                     {'independent': wanted, 'problems': problems})
    return check('declared_totals', 'pass', '声明的接收与完成总数与逐请求重算一致',
                 {'independent': wanted})


def coverage_check(history, requests, claims, transfers):
    """Four writers, two claimers and two opposite handoffs, cross-checked.

    The drill's own concurrency plan is a client-side observation: it knows how
    many writer and consumer threads it started. That plan is accepted as a
    declaration, then checked against what the traffic actually shows, so a
    claimed coverage that the recording contradicts is still a failure.
    """
    plan = history.get('coverage') if isinstance(history.get('coverage'), dict) else {}
    planned_writers = plan.get('writers')
    planned_claimers = plan.get('claimers')
    observed_writers = sorted({row.get('writer') for row in (requests or [])
                               if type(row.get('writer')) is int})
    observed_claimers = sorted({row.get('source') for row in (claims or [])
                                if isinstance(row.get('source'), str)
                                and row['source'].startswith('consumer')})
    bands = {}
    for row in requests or []:
        if isinstance(row.get('band'), str):
            bands[row['band']] = bands.get(row['band'], 0) + 1
    hot_band = max(bands, key=lambda band: (bands[band], band)) if bands else None
    hot_directions = sorted({f'{row["origin"]}->{row["target"]}'
                             for row in transfers if row.get('band') == hot_band})
    problems = []
    if not isinstance(planned_writers, int) or planned_writers < 4:
        problems.append({'field': 'planned_writers', 'observed': planned_writers,
                         'required': 4})
    if not isinstance(planned_claimers, int) or planned_claimers < 2:
        problems.append({'field': 'planned_claimers', 'observed': planned_claimers,
                         'required': 2})
    if len(observed_writers) < 4:
        problems.append({'field': 'observed_writers', 'observed': observed_writers,
                         'required': 4})
    claimer_gap = claims and len(observed_claimers) < 2
    if len(requests or []) < 64:
        problems.append({'field': 'requests', 'observed': len(requests or []),
                         'required': 64})
    if 'reed->mist' not in hot_directions or 'mist->reed' not in hot_directions:
        problems.append({'field': 'directions_on_hot_band', 'band': hot_band,
                         'observed': hot_directions,
                         'required': ['mist->reed', 'reed->mist']})
    if problems:
        return check('coverage', 'fail',
                     '证据未显示四路写入、两路领取、同带两次反向交接或足量请求',
                     {'problems': problems})
    if claimer_gap:
        return check('coverage', 'undecided', '领取来源未记录，无法核对两路领取',
                     {'declared_claimers': planned_claimers})
    return check('coverage', 'pass',
                 '四路写入、两路领取与同带两次方向相反的交接均已核对',
                 {'planned': {'writers': planned_writers, 'claimers': planned_claimers},
                  'observed_writers': observed_writers,
                  'observed_claimers': observed_claimers,
                  'requests': len(requests or []), 'hot_band': hot_band,
                  'directions': hot_directions})


def competition_check(history):
    """A losing transfer request must be refused and leave no effect."""
    row = history.get('competition')
    if not isinstance(row, dict):
        return check('competitive_handoff', 'undecided', '历史未记录竞争交接')
    problems = []
    if row.get('first_activation') != 200:
        problems.append({'reason': 'first_activation_not_confirmed',
                         'observed': row.get('first_activation')})
    if row.get('stale_status') != 409:
        problems.append({'reason': 'losing_request_not_refused',
                         'observed': row.get('stale_status')})
    elif row.get('stale_code') != 'stale_transfer':
        problems.append({'reason': 'losing_request_wrong_refusal',
                         'observed': row.get('stale_code')})
    if not row.get('first_ticket') or not row.get('second_ticket'):
        problems.append({'reason': 'missing_ticket'})
    if problems:
        return check('competitive_handoff', 'fail', '竞争交接未按代次拒绝后到申请',
                     {'problems': problems})
    return check('competitive_handoff', 'pass', '先到交接生效，后到申请按代次被拒',
                 {'competition': row})


def isolation_check(history):
    foreign = history.get('foreign')
    if foreign is None:
        return check('isolation', 'undecided', '历史未记录非本次演练的领取检查')
    if foreign:
        return check('isolation', 'undecided', '出现非本次演练的领取，逐请求证据不完整',
                     {'foreign': foreign[:16]})
    return check('isolation', 'pass', '未出现非本次演练的领取')


def time_check(timing):
    if not isinstance(timing, dict):
        return check('time_budget', 'undecided', '历史未记录压测时间窗')
    start, finish = timing.get('stress_started_ms'), timing.get('report_ready_ms')
    if type(start) is not int or type(finish) is not int:
        return check('time_budget', 'undecided', '压测时间窗不完整')
    spent = finish - start
    evidence = {'started_ms': start, 'report_ready_ms': finish,
                'spent_ms': spent, 'budget_ms': BUDGET_MS}
    if spent > BUDGET_MS:
        return check('time_budget', 'fail', '整组验收超出 45 秒预算', evidence)
    return check('time_budget', 'pass', '整组验收在 45 秒预算内', evidence)


# --------------------------------------------------------------------------
# per-request evidence
# --------------------------------------------------------------------------

def request_check(row, view, claim_map):
    job = row.get('id')
    if type(job) is not int:
        return check(f'request:{job}', 'fail', '请求缺少持久接收号',
                     {'key': row.get('key')})
    _, by_seq = intake_index(view)
    if job not in by_seq:
        return check(f'request:{job}', 'fail', '请求没有对应的接收日志条目',
                     {'key': row.get('key'), 'sender': row.get('sender')})
    event = by_seq[job]
    if (event.get('sender'), event.get('key'), event.get('band'), event.get('item')) != \
            (row.get('sender'), row.get('key'), row.get('band'), row.get('item')):
        return check(f'request:{job}', 'fail', '接收条目的绑定内容与请求不同',
                     {'entry': event})
    attempts = [item for item in (row.get('attempts') or []) if isinstance(item, dict)]
    evidence_attempts = [{'attempt': item.get('attempt'),
                          'token': token_mark(item.get('token')),
                          'pool': (claim_map.get(item.get('token')) or {}).get('pool'),
                          'epoch': (claim_map.get(item.get('token')) or {}).get('epoch'),
                          'issued_at': (claim_map.get(item.get('token')) or {}).get('received_at'),
                          'deadline': (claim_map.get(item.get('token')) or {}).get('deadline'),
                          'settled': item.get('settled')}
                         for item in attempts if type(item.get('attempt')) is int]
    evidence_attempts.sort(key=lambda item: item['attempt'])
    finished = finish_index(view).get(job) or []
    evidence = {'id': job, 'key': row.get('key'), 'band': row.get('band'),
                'attempts': evidence_attempts,
                'results': [{'outcome': item.get('settled'),
                             'event': (item.get('result') or {}).get('event')}
                            for item in (row.get('results') or [])],
                'finish_events': [{'seq': item['seq'],
                                   'attempt': item['event'].get('attempt'),
                                   'pool': item['event'].get('pool'),
                                   'epoch': item['event'].get('epoch'),
                                   'outcome': item['event'].get('outcome')}
                                  for item in finished]}
    if not attempts:
        return check(f'request:{job}', 'undecided', '请求未附尝试记录', evidence)
    if not claim_map:
        return check(f'request:{job}', 'undecided', '历史缺少领取凭据，无法归属尝试',
                     evidence)
    if not row.get('outcome'):
        return check(f'request:{job}', 'pass', '请求在途或未报告终态', evidence)
    if len(finished) != 1:
        return check(f'request:{job}', 'fail', '报告的终态没有唯一终止事件', evidence)
    presented = finished[0]['event']
    if presented.get('outcome') != row['outcome']:
        return check(f'request:{job}', 'fail', '报告的终态与终止事件不同', evidence)
    latest = max(item['attempt'] for item in evidence_attempts)
    attributed = presented.get('attempt')
    if attributed != latest:
        return check(f'request:{job}', 'fail', '终止事件把确认归给被替换的旧尝试',
                     evidence | {'attributed_attempt': attributed,
                                 'latest_attempt': latest})
    witness = next((claim_map.get(item.get('token')) for item in attempts
                    if item.get('attempt') == attributed), None)
    if not witness:
        return check(f'request:{job}', 'fail',
                     '终止事件归给没有对应领取凭据的尝试',
                     evidence | {'attributed_attempt': attributed})
    if not identified(witness):
        return check(f'request:{job}', 'undecided', '领取凭据缺少签发线路，无法归属结果',
                     evidence)
    if witness.get('pool') != presented.get('pool') \
            or witness.get('epoch') != presented.get('epoch'):
        return check(f'request:{job}', 'fail', '终止事件的线路与签发凭据不同',
                     evidence | {'attributed': {'pool': presented.get('pool'),
                                                'epoch': presented.get('epoch')},
                                 'claim': {'pool': witness.get('pool'),
                                           'epoch': witness.get('epoch')}})
    return check(f'request:{job}', 'pass', '尝试、线路与结果自洽', evidence)


# --------------------------------------------------------------------------
# top level
# --------------------------------------------------------------------------

def declared_verdict_check(declared, observed):
    if not isinstance(declared, dict) or declared.get('verdict') not in DECLARED:
        return check('declared_verdict', 'undecided', '记录未声明裁决')
    wanted = DECLARED[declared['verdict']]
    if observed == wanted:
        status, detail = 'pass', '记录声明的裁决与独立重算一致'
    elif observed == 'undecided':
        status, detail = 'undecided', '记录声明了裁决，但独立重算证据不足'
    else:
        status, detail = 'fail', '记录声明的裁决与独立重算相反'
    return check('declared_verdict', status, detail,
                 {'declared': declared['verdict'], 'independent': observed,
                  'reason': declared.get('reason')})


def replay_check_record(history, verdict, required=False):
    replay = history.get('replay')
    if not isinstance(replay, dict):
        status = 'undecided' if required else 'pass'
        return check('idempotent_replay', status,
                     '记录未附重复核验结果' if required else '派生对照，无重复核验要求')
    expected = history_digest(history)
    same = replay.get('history_digest') == expected and replay.get('verdict') == verdict
    return check('idempotent_replay', 'pass' if same else 'fail',
                 '同一份已记录历史重复核验得到相同裁决',
                 {'recorded': {'history_digest': replay.get('history_digest'),
                               'verdict': replay.get('verdict')},
                  'recomputed': {'history_digest': expected, 'verdict': verdict}})


def verify_history(history):
    """Deterministic verdict for one recorded drill history."""
    view = journal_view(history)
    initial = initial_routes(history)
    transfers = transfer_rows(history)
    requests = [row for row in (history.get('requests') or []) if isinstance(row, dict)]
    requests.sort(key=lambda row: (row.get('id') if type(row.get('id')) is int else 2**63,
                                   str(row.get('key'))))
    claims = history.get('claims') or []
    claim_map = claim_index(claims)
    settle_rows = history.get('settles') or []
    snapshots = history.get('snapshots') if isinstance(history.get('snapshots'), dict) else {}
    declared = history.get('declared') if isinstance(history.get('declared'), dict) else {}
    requirements = history.get('requirements') if isinstance(history.get('requirements'),
                                                             dict) else {}

    checks = [
        journal_check(view, snapshots),
        intake_check(view, requests),
        intake_replay_check(view, requests),
        mirror_check(view, snapshots),
        attribution_check(requests, claims, initial, transfers),
        reissue_check(requests, claims, initial, transfers),
        old_line_check(view, requests, claims, transfers),
        settle_check(view, requests, settle_rows, claims),
        resend_check(view, history.get('resends') or [], claims),
        result_check(view, requests),
        totals_check(requests, declared),
    ]
    if requirements.get('coverage'):
        checks.append(coverage_check(history, requests, claims, transfers))
    if requirements.get('isolation'):
        checks.append(isolation_check(history))
    if requirements.get('competition'):
        checks.append(competition_check(history))
    if requirements.get('time_budget'):
        checks.append(time_check(history.get('timing')))
    checks.extend(request_check(row, view, claim_map) for row in requests)

    # The verdict is computed from evidence alone. The production self-report
    # and the record's own replay annotation are compared against it afterwards
    # and never feed back into it.
    independent = aggregate([item['status'] for item in checks])
    replay = replay_check_record(history, independent,
                                 required=bool(history.get('recorded_replay')))
    checks.append(replay)
    claim = declared_verdict_check(declared, independent)

    statuses = {'pass': [], 'undecided': [], 'fail': []}
    for item in checks:
        statuses[item['status']].append(item['id'])
    verdict = 'fail' if statuses['fail'] else 'undecided' if statuses['undecided'] else 'pass'
    production = {'declared': declared.get('verdict'),
                  'independent': independent,
                  'agrees': claim['status'] == 'pass' and independent != 'undecided',
                  'detail': claim['detail'],
                  'reason': declared.get('reason')}
    return {
        'verdict': verdict,
        'independent_verdict': independent,
        'production_claim': production,
        'statuses': {key: sorted(value) for key, value in statuses.items()},
        'checks': sorted(checks, key=lambda item: item['id']),
        'journal': {'head': view['head'], 'digest': view['digest'],
                    'counts': view['counts'], 'problems': view['problems']},
        'history_digest': history_digest(history),
    }


def main():
    """Re-verify an already recorded history:  python -m audit.verify history.json"""
    import sys
    if len(sys.argv) != 2:
        raise SystemExit('用法: python -m audit.verify <history.json>')
    with open(sys.argv[1], encoding='utf-8') as stream:
        history = json.load(stream)
    report = verify_history(history)
    print(json.dumps(report, ensure_ascii=False, sort_keys=True, indent=1))


if __name__ == '__main__':
    main()
