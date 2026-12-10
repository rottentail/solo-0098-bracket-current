"""Derived control histories for the acceptance report.

Each control is a deterministic transformation of the one recorded history, so
the contrasts share the same traffic, totals and two-side prefix and differ
only in the dimension under test:

``legal_old_line``
    untouched recording: an unexpired pre-switch claim confirmed on the old
    line after the switch must be accepted.
``misattributed``
    the confirmation of the reissued request is credited to the expired attempt
    it replaced, while the totals and both side summaries stay identical and the
    journal chain is re-sealed so it still verifies. Must be a failure.
``mislabelled_old_line``
    the same old-line confirmation is credited to the new line that was not in
    force when the claim was issued. Must be a failure.
``insufficient_evidence``
    claim windows, settlement records and resend receipts are dropped while the
    tokens, totals and both side summaries stay. Attribution must become
    undecidable rather than silently passing.
"""
import copy

from .verify import canonical, extend, START


def _forget_replay(history):
    """A derived control is not a recorded replay; drop the inherited claim."""
    history.pop('replay', None)
    history.pop('recorded_replay', None)
    return history


def _rechain(history):
    """Re-seal the journal after an event edit and rebind both side witnesses."""
    digest = START
    for row in sorted(history['journal'], key=lambda item: item['seq']):
        digest = extend(digest, canonical(row['event']))
        row['digest'] = digest
    head = max(row['seq'] for row in history['journal'])
    history['snapshots']['desk_head']['digest'] = digest
    history['snapshots']['desk_head']['head'] = head
    history['snapshots']['fence'] = head
    for pool, rows in history['snapshots']['sides'].items():
        for row in rows:
            row['fence'] = head
            row['head'] = max(row['head'], head)
            row['digest'] = digest
    return history


def _finish_event(history, job):
    for row in sorted(history['journal'], key=lambda item: item['seq']):
        event = row['event']
        if event.get('kind') == 'finish' and event.get('job') == job:
            return row
    return None


def legal_old_line(history):
    return _forget_replay(copy.deepcopy(history))


def misattributed(history):
    """Credit a confirmation to the attempt that was replaced by a reissue."""
    history = copy.deepcopy(history)
    request = next(row for row in history['requests'] if row.get('reissued'))
    attempts = sorted((row for row in history['claims'] if row['job'] == request['id']),
                      key=lambda row: row['attempt'])
    if len(attempts) < 2:
        raise ValueError('对照样本需要一次过期重领')
    replaced, current = attempts[0], attempts[-1]
    event = _finish_event(history, request['id'])
    if event is None:
        raise ValueError('对照样本需要一个终止事件')
    if event['event']['attempt'] != current['attempt']:
        raise ValueError('终止事件并非归给最新尝试，样本不适用')
    event['event']['attempt'] = replaced['attempt']
    event['event']['pool'] = replaced['pool']
    event['event']['epoch'] = replaced['epoch']
    return _rechain(_forget_replay(history))


def mislabelled_old_line(history):
    """Credit an old-line confirmation to the line that replaced it."""
    history = copy.deepcopy(history)
    request = next(row for row in history['requests'] if row.get('old_line'))
    claim = next(row for row in history['claims'] if row['job'] == request['id'])
    switch = next(row for row in history['transfers']
                  if row['band'] == request['band'] and row['origin'] == claim['pool'])
    event = _finish_event(history, request['id'])
    if event is None:
        raise ValueError('对照样本需要一个终止事件')
    if event['event']['pool'] != claim['pool']:
        raise ValueError('终止事件并非旧线路样本')
    event['event']['pool'] = switch['target']
    event['event']['epoch'] = switch['epoch'] + 1
    return _rechain(_forget_replay(history))


def insufficient_evidence(history):
    """Drop the claim windows, keeping tokens, results and totals intact."""
    history = copy.deepcopy(history)
    history['claims'] = [{'token': row['token'], 'job': row['job'],
                          'attempt': row['attempt']} for row in history['claims']]
    for request in history['requests']:
        for attempt in request.get('attempts') or []:
            attempt.pop('settled', None)
    history['settles'] = []
    history['resends'] = []
    return _forget_replay(history)
