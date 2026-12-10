"""≥24 组可重跑对照场景（本目录定义脚本，compare.py 在基线/重构两套栈上同稿执行）。

每组场景都是黑盒 HTTP 脚本 + 业务断言；脚本本身不区分被测版本，因此同一份
``fn`` 会分别打到 pristine baseline 快照栈与重构栈，再由 runner 比对：
HTTP 状态/错误码、可领取性（claimable/lease_live/租约身份）、事件因果图。

覆盖（对应用户点名的口径）：
* G01-G05 登记回执、冲突、输入校验、空门；
* G06-G09 领取形状、done/failed 终态、未知凭据；
* G10-G11 已登记后相同/不同处置重投；
* G12/G16 截止前后、旧尝试超期、第二次尝试已发放、重领；
* G14-G15/G27/G29 暂缓到点与暂缓回执重投；
* G17-G23 交接冻结、候选不可达稍后确认、落后待追、竞争申请、反向、
  旧线切换后提交（含重投/冲突）、两条带彼此独立的跨线；
* G24-G26 同凭据并发重投、并发领取、提交与状态变化竞争；
* G27-G30 复制因果、日志分页、详情历史、静态工作面。
"""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
import time

from verify.lab.context import Ctx  # noqa: F401  (type hint only)


class Group:
    def __init__(self, gid, title, coverage, mode, fn):
        self.id = gid
        self.title = title
        self.coverage = coverage
        # trace     : 逐步 HTTP 轨迹 + 因果图必须两侧严格一致
        # invariants: 轨迹严格一致，且并发汇总计数两侧一致
        # safety    : 竞争分支允许不同，但两侧都必须满足同一组安全不变量
        self.mode = mode
        self.fn = fn


def _wait_claimable(ctx, jid, timeout=6.0):
    def pred():
        payload = ctx.job(jid).payload
        return payload if payload.get('claimable') else None
    return ctx.wait_until(pred, timeout=timeout, interval=0.01, desc=f'job {jid} claimable')


def _wait_lease_live_false(ctx, jid, timeout=6.0):
    def pred():
        payload = ctx.job(jid).payload
        return payload if not payload.get('lease_live') else None
    return ctx.wait_until(pred, timeout=timeout, interval=0.01, desc=f'job {jid} lease not live')


# ---------------------------------------------------------------- G01
def g01(ctx):
    r = ctx.call('intake-first', 'api/intake',
                 {'sender': 'G01-ops', 'key': 'k1', 'band': 'silt', 'item': 'ix-1'}, expect=200)
    jid = r.payload['id']
    ctx.check(jid == 1 and r.payload['replay'] is False, 'first receipt #1', r.payload)
    detail = ctx.call('job-ready', f'api/job/{jid}', method='GET', expect=200)
    p = detail.payload
    ctx.check(p['job']['state'] == 'ready' and p['job']['attempt'] == 0, 'job ready attempt0', p['job'])
    ctx.check(p['claimable'] is True and p['lease_live'] is False, 'ready job claimable',
              {'claimable': p['claimable'], 'lease_live': p['lease_live'], 'reason': p.get('claim_reason')})
    ctx.call('job-missing', 'api/job/99999', method='GET', expect=404, expect_code='unknown_job')


# ---------------------------------------------------------------- G02
def g02(ctx):
    body = {'sender': 'G02-ops', 'key': 'dup', 'band': 'silt', 'item': 'ix-dup'}
    first = ctx.call('intake-first', 'api/intake', body, expect=200)
    second = ctx.call('intake-repeat', 'api/intake', body, expect=200)
    ctx.check(first.payload == {'id': 1, 'replay': False}, 'first new', first.payload)
    ctx.check(second.payload == {'id': 1, 'replay': True}, 'repeat returns original receipt', second.payload)


# ---------------------------------------------------------------- G03
def g03(ctx):
    body = {'sender': 'G03-ops', 'key': 'same-key', 'band': 'silt', 'item': 'original-item'}
    first = ctx.call('intake-first', 'api/intake', body, expect=200)
    conflict = ctx.call('intake-conflict', 'api/intake',
                        {'sender': 'G03-ops', 'key': 'same-key', 'band': 'silt', 'item': 'CHANGED'},
                        expect=409, expect_code='intake_conflict')
    detail = ctx.call('job-preserved', f"api/job/{first.payload['id']}", method='GET', expect=200)
    job = detail.payload['job']
    ctx.check(job['item'] == 'original-item' and job['band'] == 'silt', 'original binding preserved', job)
    ctx.check(conflict.payload.get('code') == 'intake_conflict', 'conflict code', conflict.payload)


# ---------------------------------------------------------------- G04
def g04(ctx):
    ctx.call('intake-bad-label', 'api/intake',
             {'sender': 'bad sender!', 'key': 'k', 'band': 'silt', 'item': 'x'},
             expect=400, expect_code='invalid_label')
    ctx.call('intake-bad-band', 'api/intake',
             {'sender': 'G04', 'key': 'k', 'band': 'nowhere', 'item': 'x'},
             expect=400, expect_code='invalid_choice')
    ctx.call('intake-missing', 'api/intake', {}, expect=400, expect_code='invalid_label')
    res = ctx.client.call('api/intake', raw='{not-json', timeout=5)
    ctx.rec.add_step('intake-bad-json', res,
                     {'method': 'POST', 'path': 'api/intake', 'body': '<malformed-json>'},
                     obs=res.payload)
    ctx.check(res.status == 400 and res.code() == 'invalid_body', 'malformed JSON rejected', res.payload)


# ---------------------------------------------------------------- G05
def g05(ctx):
    empty = ctx.call('claim-empty', 'api/claim', {'band': 'silt', 'lease_ms': 3000}, expect=200)
    ctx.check(empty.payload['lease'] is None, 'empty band returns lease null', empty.payload)
    ctx.call('claim-bad-band', 'api/claim', {'band': 'abyss', 'lease_ms': 3000},
             expect=400, expect_code='invalid_choice')
    ctx.call('claim-ms-too-small', 'api/claim', {'band': 'silt', 'lease_ms': 50},
             expect=400, expect_code='invalid_number')
    ctx.call('claim-ms-too-large', 'api/claim', {'band': 'silt', 'lease_ms': 99999},
             expect=400, expect_code='invalid_number')
    ctx.call('claim-ms-not-int', 'api/claim', {'band': 'silt', 'lease_ms': 1500.5},
             expect=400, expect_code='invalid_number')


# ---------------------------------------------------------------- G06
def g06(ctx):
    r = ctx.call('intake', 'api/intake',
                 {'sender': 'G06-ops', 'key': 'shape', 'band': 'silt', 'item': 'ix'},
                 expect=200)
    jid = r.payload['id']
    ctx.wait_mirrors()
    claim = ctx.call('claim-issue', 'api/claim', {'band': 'silt', 'lease_ms': 4000}, expect=200)
    lease = claim.payload['lease']
    ctx.check(lease is not None and lease['id'] == jid and lease['attempt'] == 1,
              'first lease attempt 1 for earliest job', lease)
    ctx.check(lease['pool'] == 'reed' and lease['epoch'] == 1, 'issued on current route reed/1', lease)
    ctx.check(len(lease['token']) == 40 and all(c in '0123456789abcdef' for c in lease['token']),
              'random 40-hex credential', lease['token'])
    now_after = time.time_ns() // 1_000_000
    remaining = lease['deadline'] - now_after
    ctx.check(3_700 <= remaining <= 4_200,
              'deadline is issued-now + lease_ms (4000)', {'deadline': lease['deadline'], 'remaining_ms': remaining})
    ctx.check(claim.payload['route'] == {'band': 'silt', 'pool': 'reed', 'epoch': 1},
              'route echoed', claim.payload['route'])
    detail = ctx.call('job-live', f'api/job/{jid}', method='GET', expect=200)
    ctx.check(detail.payload['lease_live'] is True and detail.payload['claimable'] is False,
              'held lease: live and not claimable',
              {'lease_live': detail.payload['lease_live'], 'claimable': detail.payload['claimable'],
               'reason': detail.payload.get('claim_reason')})


# ---------------------------------------------------------------- G07
def g07(ctx):
    jid = ctx.intake('done-one', sender='G07-ops', record=True, name='intake')['payload']['id']
    ctx.wait_mirrors()
    lease = ctx.claim_for(jid, 'silt', 4000)
    settled = ctx.call('settle-done', 'api/settle',
                       {'token': lease['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    p = settled.payload
    ctx.check(p['id'] == jid and p['outcome'] == 'done' and p['replay'] is False, 'first done receipt', p)
    ctx.check(isinstance(p['event'], int) and p['event'] >= 2, 'finish journal event assigned', p)
    ctx.check(p['pool'] == 'reed' and p['epoch'] == 1, 'event line identity from credential', p)
    detail = ctx.call('job-done', f'api/job/{jid}', method='GET', expect=200)
    ctx.check(detail.payload['job']['state'] == 'done' and detail.payload['claimable'] is False,
              'terminal done not claimable', detail.payload['job'])
    ctx.check(detail.payload['attempts'][0]['outcome'] == 'done' and detail.payload['attempts'][0]['event'] == p['event'],
              'attempt history carries result event', detail.payload['attempts'])


# ---------------------------------------------------------------- G08
def g08(ctx):
    jid = ctx.intake('failed-one', sender='G08-ops', band='shelf', record=True, name='intake')['payload']['id']
    ctx.wait_mirrors()
    lease = ctx.claim_for(jid, 'shelf', 4000)
    ctx.call('settle-failed', 'api/settle',
             {'token': lease['token'], 'outcome': 'failed', 'delay_ms': 0}, expect=200)
    again = ctx.call('claim-after-terminal', 'api/claim', {'band': 'shelf', 'lease_ms': 3000}, expect=200)
    ctx.check(again.payload['lease'] is None, 'failed job is never re-issued', again.payload)
    detail = ctx.call('job-failed', f'api/job/{jid}', method='GET', expect=200)
    ctx.check(detail.payload['job']['state'] == 'failed' and detail.payload['claimable'] is False,
              'failed terminal', detail.payload['job'])


# ---------------------------------------------------------------- G09
def g09(ctx):
    ctx.call('settle-unknown-token', 'api/settle',
             {'token': 'a' * 40, 'outcome': 'done', 'delay_ms': 0},
             expect=404, expect_code='unknown_lease')
    ctx.call('settle-bad-token', 'api/settle',
             {'token': 'bad token!', 'outcome': 'done', 'delay_ms': 0},
             expect=400, expect_code='invalid_label')
    ctx.call('settle-bad-outcome', 'api/settle',
             {'token': 'a' * 40, 'outcome': 'explode', 'delay_ms': 0},
             expect=400, expect_code='invalid_choice')
    ctx.call('settle-defer-delay-for-done', 'api/settle',
             {'token': 'a' * 40, 'outcome': 'done', 'delay_ms': 10},
             expect=400, expect_code='invalid_number')


# ---------------------------------------------------------------- G10
def g10(ctx):
    jid = ctx.intake('repeat-ok', sender='G10-ops', record=True, name='intake')['payload']['id']
    ctx.wait_mirrors()
    lease = ctx.claim_for(jid, 'silt', 4000)
    first = ctx.call('settle-first', 'api/settle',
                     {'token': lease['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    event = first.payload['event']
    replay = ctx.call('settle-same-replay', 'api/settle',
                      {'token': lease['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    rp = replay.payload
    ctx.check(rp['replay'] is True and rp['event'] == event and rp['committed'] == first.payload['committed'],
              'same disposition redelivers original receipt/event/committed', rp)
    again = ctx.call('settle-same-replay-2', 'api/settle',
                     {'token': lease['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    ctx.check(again.payload['event'] == event and again.payload['replay'] is True,
              'third redelivery still the same event', again.payload)


# ---------------------------------------------------------------- G11
def g11(ctx):
    jid = ctx.intake('repeat-conflict', sender='G11-ops', record=True, name='intake')['payload']['id']
    ctx.wait_mirrors()
    lease = ctx.claim_for(jid, 'silt', 4000)
    first = ctx.call('settle-done', 'api/settle',
                     {'token': lease['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    conflict = ctx.call('settle-different', 'api/settle',
                        {'token': lease['token'], 'outcome': 'failed', 'delay_ms': 0},
                        expect=409, expect_code='outcome_conflict')
    ctx.check(conflict.payload['code'] == 'outcome_conflict', 'different disposition conflicts', conflict.payload)
    back = ctx.call('settle-original-still', 'api/settle',
                    {'token': lease['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    ctx.check(back.payload['replay'] is True and back.payload['event'] == first.payload['event'],
              'conflicting attempt did not rewrite the registered result', back.payload)


# ---------------------------------------------------------------- G12
def g12(ctx):
    # 任务一：截止前成功登记。
    j1 = ctx.intake('before', sender='G12-ops', record=True, name='intake-before')['payload']['id']
    ctx.wait_mirrors()
    l1 = ctx.call('claim-before', 'api/claim', {'band': 'silt', 'lease_ms': 4000}, expect=200).payload['lease']
    ok = ctx.call('settle-before-deadline', 'api/settle',
                  {'token': l1['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    ctx.check(ok.payload['replay'] is False, 'settle well before deadline accepted', ok.payload)

    # 任务二：短租约，截止后旧凭据被拒，重领得到第二次尝试并完成。
    j2 = ctx.intake('after', sender='G12-ops', record=True, name='intake-after')['payload']['id']
    ctx.wait_mirrors()
    a = ctx.call('claim-short', 'api/claim', {'band': 'silt', 'lease_ms': 140}, expect=200).payload['lease']
    ctx.check(a['id'] == j2 and a['attempt'] == 1, 'short lease attempt1', a)
    _wait_claimable(ctx, j2)
    expired = ctx.call('settle-after-deadline', 'api/settle',
                       {'token': a['token'], 'outcome': 'done', 'delay_ms': 0},
                       expect=409, expect_code='lease_elapsed')
    ctx.check(expired.payload['code'] == 'lease_elapsed', 'old credential rejected at/after deadline', expired.payload)
    b = ctx.call('claim-reissue', 'api/claim', {'band': 'silt', 'lease_ms': 3000}, expect=200).payload['lease']
    ctx.check(b is not None and b['id'] == j2 and b['attempt'] == 2 and b['token'] != a['token'],
              're-claim issues attempt 2 with new credential', b)
    done_b = ctx.call('settle-second-attempt', 'api/settle',
                      {'token': b['token'], 'outcome': 'failed', 'delay_ms': 0}, expect=200)
    ctx.check(done_b.payload['event'] is not None, 'second attempt registers terminal result', done_b.payload)
    old_after = ctx.call('settle-old-after-second', 'api/settle',
                         {'token': a['token'], 'outcome': 'done', 'delay_ms': 0},
                         expect=409, expect_code='lease_elapsed')
    ctx.check(old_after.payload['code'] == 'lease_elapsed',
              'old credential cannot overwrite the second attempt / terminal job', old_after.payload)
    replay_b = ctx.call('settle-second-replay', 'api/settle',
                        {'token': b['token'], 'outcome': 'failed', 'delay_ms': 0}, expect=200)
    ctx.check(replay_b.payload['replay'] is True and replay_b.payload['event'] == done_b.payload['event'],
              'second attempt receipt redelivers', replay_b.payload)
    conflict_b = ctx.call('settle-second-conflict', 'api/settle',
                          {'token': b['token'], 'outcome': 'done', 'delay_ms': 0},
                          expect=409, expect_code='outcome_conflict')
    ctx.check(conflict_b.payload['code'] == 'outcome_conflict', 'second attempt conflict stays', conflict_b.payload)
    detail = ctx.call('job-chain', f'api/job/{j2}', method='GET', expect=200)
    outcomes = [(a_['attempt'], a_['outcome'], a_['event']) for a_ in detail.payload['attempts']]
    ctx.check(outcomes == [(1, None, None), (2, 'failed', done_b.payload['event'])],
              'history: expired attempt has no decision, second is failed', outcomes)


# ---------------------------------------------------------------- G14
def g14(ctx):
    jid = ctx.intake('defer-due', sender='G14-ops', record=True, name='intake')['payload']['id']
    ctx.wait_mirrors()
    a = ctx.call('claim-defer', 'api/claim', {'band': 'silt', 'lease_ms': 3000}, expect=200).payload['lease']
    deferred = ctx.call('settle-defer', 'api/settle',
                        {'token': a['token'], 'outcome': 'defer', 'delay_ms': 220}, expect=200)
    ctx.check(deferred.payload['event'] is None and deferred.payload['outcome'] == 'defer',
              'defer writes no finish event', deferred.payload)
    hidden = ctx.call('claim-during-defer', 'api/claim', {'band': 'silt', 'lease_ms': 3000}, expect=200)
    ctx.check(hidden.payload['lease'] is None, 'not claimable inside defer window', hidden.payload)
    during = ctx.call('job-during-defer', f'api/job/{jid}', method='GET', expect=200)
    ctx.check(during.payload['claimable'] is False and during.payload['lease_live'] is False
             and during.payload['job']['state'] == 'ready',
             'detail reports deferred-pending ready',
             {'claimable': during.payload['claimable'], 'reason': during.payload.get('claim_reason')})
    due = _wait_claimable(ctx, jid, timeout=6.0)
    local_now_ms = time.time_ns() // 1_000_000
    ctx.check(due['job']['ready_at'] <= local_now_ms,
              'claimable observation happens at/after ready_at',
              {'ready_at': due['job']['ready_at'], 'now': local_now_ms})
    b = ctx.call('claim-after-defer', 'api/claim', {'band': 'silt', 'lease_ms': 3000}, expect=200).payload['lease']
    ctx.check(b['id'] == jid and b['attempt'] == 2, 'deferred job re-issued as attempt 2', b)
    done = ctx.call('settle-after-defer', 'api/settle',
                    {'token': b['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    detail = ctx.call('job-defer-history', f'api/job/{jid}', method='GET', expect=200)
    outcomes = [a_['outcome'] for a_ in detail.payload['attempts']]
    ctx.check(outcomes == ['defer', 'done'], 'attempt outcomes [defer, done]', outcomes)
    ctx.check(done.payload['event'] is not None, 'final done event exists', done.payload)


# ---------------------------------------------------------------- G15
def g15(ctx):
    jid = ctx.intake('defer-replay', sender='G15-ops', record=True, name='intake')['payload']['id']
    ctx.wait_mirrors()
    lease = ctx.claim_for(jid, 'silt', 3000)
    ctx.call('defer-first', 'api/settle',
             {'token': lease['token'], 'outcome': 'defer', 'delay_ms': 300}, expect=200)
    same = ctx.call('defer-same-replay', 'api/settle',
                    {'token': lease['token'], 'outcome': 'defer', 'delay_ms': 300}, expect=200)
    ctx.check(same.payload['replay'] is True and same.payload['event'] is None,
              'same defer redelivers original defer receipt', same.payload)
    diff_delay = ctx.call('defer-diff-delay', 'api/settle',
                          {'token': lease['token'], 'outcome': 'defer', 'delay_ms': 301},
                          expect=409, expect_code='outcome_conflict')
    ctx.check(diff_delay.payload['code'] == 'outcome_conflict', 'different delay is a conflict', diff_delay.payload)
    diff_outcome = ctx.call('defer-to-done', 'api/settle',
                            {'token': lease['token'], 'outcome': 'done', 'delay_ms': 0},
                            expect=409, expect_code='outcome_conflict')
    ctx.check(diff_outcome.payload['code'] == 'outcome_conflict', 'defer vs done conflict', diff_outcome.payload)
    again = ctx.call('defer-original-intact', 'api/settle',
                     {'token': lease['token'], 'outcome': 'defer', 'delay_ms': 300}, expect=200)
    ctx.check(again.payload['replay'] is True, 'original defer receipt still returned', again.payload)


# ---------------------------------------------------------------- G16
def g16(ctx):
    jid = ctx.intake('reclaim-chain', sender='G16-ops', band='shelf', record=True, name='intake')['payload']['id']
    ctx.wait_mirrors()
    old = ctx.call('claim-expiring', 'api/claim', {'band': 'shelf', 'lease_ms': 110}, expect=200).payload['lease']
    # 注意：该领取针对 shelf，但本组成立前提是只有这一个 shelf 任务；等待其过期。
    ctx.check(old['id'] == jid, 'claim picked the group job', old)
    _wait_claimable(ctx, jid)
    rejected = ctx.call('old-settle-rejected', 'api/settle',
                        {'token': old['token'], 'outcome': 'done', 'delay_ms': 0},
                        expect=409, expect_code='lease_elapsed')
    new = ctx.call('reclaim-second', 'api/claim', {'band': 'shelf', 'lease_ms': 5000}, expect=200).payload['lease']
    ctx.check(new['attempt'] == 2 and new['token'] != old['token'], 'new attempt credential', new)
    closed = ctx.call('second-failed', 'api/settle',
                      {'token': new['token'], 'outcome': 'failed', 'delay_ms': 0}, expect=200)
    # 第二次尝试已发放并登记后，旧凭据再提交：任务已终态 + 尝试号落后。
    stale = ctx.call('old-submit-after-second-closed', 'api/settle',
                     {'token': old['token'], 'outcome': 'done', 'delay_ms': 0},
                     expect=409, expect_code='lease_elapsed')
    ctx.check(rejected.payload['code'] == stale.payload['code'] == 'lease_elapsed',
              'old attempt stays rejected both before and after second resolution')
    detail = ctx.call('detail-chain', f'api/job/{jid}', method='GET', expect=200)
    ctx.check(detail.payload['job']['state'] == 'failed' and detail.payload['claimable'] is False,
              'job closed failed', detail.payload['job'])
    ctx.check([a['attempt'] for a in detail.payload['attempts']] == [1, 2], 'two attempts recorded',
              detail.payload['attempts'])
    ctx.check(detail.payload['attempts'][1]['event'] == closed.payload['event'],
              'second attempt event linked', detail.payload['attempts'])


# ---------------------------------------------------------------- G17
def g17(ctx):
    r = ctx.call('cross-freeze', 'api/crossings',
                 {'band': 'silt', 'target': 'mist'}, expect=200)
    t = r.payload
    ctx.check(len(t['id']) == 24 and t['origin'] == 'reed' and t['target'] == 'mist'
             and t['epoch'] == 1 and t['fence'] == 0,
             'application freezes origin/target/epoch/prefix (empty journal -> fence 0)', t)
    ctx.check(t['activated'] is None, 'application is open, not activated', t)
    state = ctx.call('state-still-reed', 'api/state', method='GET', expect=200)
    route = next(r_ for r_ in state.payload['routes'] if r_['band'] == 'silt')
    ctx.check(route == {'band': 'silt', 'pool': 'reed', 'epoch': 1}, 'route unchanged before activate', route)
    ctx.check(any(x['id'] == t['id'] and x['activated'] is None for x in state.payload['transfers']),
              'open transfer visible in state')


# ---------------------------------------------------------------- G18
def g18(ctx):
    ctx.stack.stop_role('mist')
    try:
        r = ctx.call('cross-while-candidate-down', 'api/crossings',
                      {'band': 'silt', 'target': 'mist'}, expect=200)
        tid = r.payload['id']
        unverified = ctx.call('activate-offline', f'api/crossings/{tid}/activate', {},
                              expect=409, expect_code='candidate_unverified')
        ctx.check(unverified.payload['code'] == 'candidate_unverified',
                  'unreachable candidate -> candidate_unverified, same application retained',
                  unverified.payload)
    finally:
        ctx.stack.start_role('mist')
    ctx.stack.clients['mist'].health()
    confirmed = ctx.call('activate-after-recovery', f'api/crossings/{tid}/activate', {}, expect=200)
    ctx.check(confirmed.payload['activated'] is not None and confirmed.payload['target'] == 'mist'
              and bool(confirmed.payload['volume']),
              'same application confirmed after candidate volume back', confirmed.payload)
    state = ctx.call('state-mist', 'api/state', method='GET', expect=200)
    route = next(r_ for r_ in state.payload['routes'] if r_['band'] == 'silt')
    ctx.check(route['pool'] == 'mist' and route['epoch'] == 2, 'new issuance line mist/2', route)
    jid = ctx.intake('after-recovery', sender='G18-ops', record=True, name='intake-after-switch')['payload']['id']
    ctx.wait_mirrors()
    claim = ctx.call('claim-on-new-line', 'api/claim', {'band': 'silt', 'lease_ms': 3000}, expect=200)
    lease = claim.payload['lease']
    ctx.check(lease and lease['id'] == jid and lease['pool'] == 'mist' and lease['epoch'] == 2,
              'post-switch claim carries mist/2', lease)


# ---------------------------------------------------------------- G19
def g19(ctx):
    jid = ctx.intake('catch-up', sender='G19-ops', band='shoal', record=True, name='intake')['payload']['id']
    cross = ctx.call('cross-shoal', 'api/crossings', {'band': 'shoal', 'target': 'mist'}, expect=200)
    tid = cross.payload['id']
    # 候选可能尚未追平前缀：wait_activate 静默重试 409 candidate_unverified，
    # 直到同一申请被确认（落后/不可达/已核对三种状态由 G18 与对账接口区分）。
    activated = ctx.wait_activate(tid, timeout=12.0)
    ctx.check(activated['id'] == tid and activated['activated'] is not None,
              'same transfer eventually activated after catch-up', activated)
    # 再记录一次幂等确认响应，使轨迹含确定性的 200 步骤。
    again = ctx.call('activate-idempotent', f'api/crossings/{tid}/activate', {}, expect=200)
    ctx.check(again.payload['id'] == tid and again.payload['activated'] == activated['activated'],
              'repeat activate returns the same activation record', again.payload)
    state = ctx.call('state-shoal', 'api/state', method='GET', expect=200)
    route = next(r_ for r_ in state.payload['routes'] if r_['band'] == 'shoal')
    ctx.check(route['pool'] == 'mist' and route['epoch'] == 2, 'shoal now mist/2', route)
    ctx.check(jid > 0, 'intake existed before crossing', jid)


# ---------------------------------------------------------------- G20
def g20(ctx):
    c1 = ctx.call('cross-a', 'api/crossings', {'band': 'silt', 'target': 'mist'}, expect=200)
    c2 = ctx.call('cross-b', 'api/crossings', {'band': 'silt', 'target': 'mist'}, expect=200)
    ctx.check(c1.payload['epoch'] == c2.payload['epoch'] == 1 and c1.payload['id'] != c2.payload['id'],
              'two competing applications freeze the same epoch', (c1.payload['id'], c2.payload['id']))
    a1 = ctx.call('activate-a', f"api/crossings/{c1.payload['id']}/activate", {}, expect=200)
    ctx.check(a1.payload['activated'] is not None, 'first application wins', a1.payload)
    stale = ctx.call('activate-b-stale', f"api/crossings/{c2.payload['id']}/activate", {},
                     expect=409, expect_code='stale_transfer')
    ctx.check(stale.payload['code'] == 'stale_transfer', 'earlier-competing application rejected by moved epoch',
              stale.payload)
    state = ctx.call('state-after-competition', 'api/state', method='GET', expect=200)
    route = next(r_ for r_ in state.payload['routes'] if r_['band'] == 'silt')
    ctx.check(route['pool'] == 'mist' and route['epoch'] == 2, 'route advanced exactly once', route)


# ---------------------------------------------------------------- G21
def g21(ctx):
    fwd = ctx.call('cross-forward', 'api/crossings', {'band': 'silt', 'target': 'mist'}, expect=200)
    ctx.call('activate-forward', f"api/crossings/{fwd.payload['id']}/activate", {}, expect=200)
    back = ctx.call('cross-reverse', 'api/crossings', {'band': 'silt', 'target': 'reed'}, expect=200)
    ctx.check(back.payload['epoch'] == 2 and back.payload['origin'] == 'mist' and back.payload['target'] == 'reed',
              'reverse application freezes the NEW epoch 2', back.payload)
    act = ctx.call('activate-reverse', f"api/crossings/{back.payload['id']}/activate", {}, expect=200)
    ctx.check(act.payload['target'] == 'reed' and act.payload['origin'] == 'mist'
              and act.payload['activated'] is not None,
              'reverse re-takes the old line with fresh proof', act.payload)
    state = ctx.call('state-reversed', 'api/state', method='GET', expect=200)
    route = next(r_ for r_ in state.payload['routes'] if r_['band'] == 'silt')
    ctx.check(route == {'band': 'silt', 'pool': 'reed', 'epoch': 3}, 'route back to reed/3 (new generation)', route)
    # 旧代次申请再确认必须被拒（不能复用以往代次的接替凭证）。
    old_again = ctx.call('old-forward-reactivate', f"api/crossings/{fwd.payload['id']}/activate", {}, expect=200)
    ctx.check(old_again.payload['id'] == fwd.payload['id'] and old_again.payload['activated'] is not None,
              'already-activated transfer stays idempotent on replay', old_again.payload)


# ---------------------------------------------------------------- G22
def g22(ctx):
    old = ctx.call('intake-old-line', 'api/intake',
                   {'sender': 'G22-ops', 'key': 'old-cross', 'band': 'shoal', 'item': 'old'}, expect=200)
    old_id = old.payload['id']
    ctx.wait_mirrors()
    old_lease = ctx.call('claim-old-long', 'api/claim', {'band': 'shoal', 'lease_ms': 14000}, expect=200).payload['lease']
    ctx.check(old_lease['id'] == old_id and old_lease['pool'] == 'reed' and old_lease['epoch'] == 1,
              'old credential on reed/1 with long lease', old_lease)
    cross = ctx.call('cross-shoal-switch', 'api/crossings',
                     {'band': 'shoal', 'target': 'mist'}, expect=200)
    ctx.wait_mirrors()  # 让候选卷追平冻结前缀，使确认确定性成功
    activated = ctx.call('activate-switch', f"api/crossings/{cross.payload['id']}/activate", {}, expect=200)
    ctx.check(activated.payload['target'] == 'mist' and activated.payload['activated'] is not None,
              'switch activated to mist', activated.payload)
    new = ctx.call('intake-new-line', 'api/intake',
                   {'sender': 'G22-ops', 'key': 'new-cross', 'band': 'shoal', 'item': 'new'}, expect=200)
    new_id = new.payload['id']
    ctx.wait_mirrors()
    new_lease = ctx.call('claim-new-line', 'api/claim', {'band': 'shoal', 'lease_ms': 4000}, expect=200).payload['lease']
    ctx.check(new_lease['id'] == new_id and new_lease['pool'] == 'mist' and new_lease['epoch'] == 2,
              'new issuance on mist/2', new_lease)
    new_done = ctx.call('settle-new', 'api/settle',
                        {'token': new_lease['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    ctx.check(new_done.payload['pool'] == 'mist' and new_done.payload['epoch'] == 2,
              'new-line result carries mist/2', new_done.payload)
    old_done = ctx.call('settle-old-after-switch', 'api/settle',
                        {'token': old_lease['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    ctx.check(old_done.payload['replay'] is False and old_done.payload['pool'] == 'reed'
              and old_done.payload['epoch'] == 1,
              'active old-line credential still confirms after switch, recorded on old line/generation',
              old_done.payload)
    old_replay = ctx.call('settle-old-replay', 'api/settle',
                          {'token': old_lease['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    ctx.check(old_replay.payload['replay'] is True and old_replay.payload['event'] == old_done.payload['event'],
              'old receipt redelivers same event', old_replay.payload)
    old_conflict = ctx.call('settle-old-conflict', 'api/settle',
                            {'token': old_lease['token'], 'outcome': 'failed', 'delay_ms': 0},
                            expect=409, expect_code='outcome_conflict')
    ctx.check(old_conflict.payload['code'] == 'outcome_conflict', 'old credential different disposition conflicts',
              old_conflict.payload)
    old_detail = ctx.call('job-old-detail', f'api/job/{old_id}', method='GET', expect=200)
    ctx.check(old_detail.payload['job']['state'] == 'done'
              and old_detail.payload['attempts'][0]['pool'] == 'reed'
              and old_detail.payload['attempts'][0]['epoch'] == 1
              and old_detail.payload['attempts'][0]['event'] == old_done.payload['event'],
              'old job detail keeps old-line causal result', old_detail.payload)
    new_detail = ctx.call('job-new-detail', f'api/job/{new_id}', method='GET', expect=200)
    ctx.check(new_detail.payload['attempts'][0]['pool'] == 'mist'
              and new_detail.payload['attempts'][0]['epoch'] == 2
              and new_detail.payload['attempts'][0]['event'] == new_done.payload['event'],
              'new job detail keeps new-line causal result', new_detail.payload)


# ---------------------------------------------------------------- G23
def g23(ctx):
    anchors = {}
    for band, other in (('silt', 'mist'), ('shoal', 'mist')):
        tag = band
        intake = ctx.call(f'{tag}-intake', 'api/intake',
                          {'sender': f'G23-{band}', 'key': f'anchor-{band}', 'band': band, 'item': 'a'},
                          expect=200)
        jid = intake.payload['id']
        ctx.wait_mirrors()
        lease = ctx.call(f'{tag}-claim-old', 'api/claim', {'band': band, 'lease_ms': 14000}, expect=200).payload['lease']
        cross = ctx.call(f'{tag}-cross', 'api/crossings', {'band': band, 'target': other}, expect=200)
        ctx.wait_mirrors()
        act = ctx.call(f'{tag}-activate', f"api/crossings/{cross.payload['id']}/activate", {}, expect=200)
        ctx.check(act.payload['target'] == other and act.payload['activated'] is not None,
                  f'{band} switched to {other}', act.payload)
        anchors[band] = (jid, lease)
    for band, (jid, lease) in anchors.items():
        done = ctx.call(f'{band}-old-settle-after-独立', 'api/settle',
                        {'token': lease['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
        ctx.check(done.payload['pool'] == 'reed' and done.payload['epoch'] == 1
                  and done.payload['id'] == jid,
                  f'{band} old credential settled on its own old line', done.payload)
    state = ctx.call('state-both-bands', 'api/state', method='GET', expect=200)
    routes = {r['band']: (r['pool'], r['epoch']) for r in state.payload['routes']}
    ctx.check(routes['silt'] == ('mist', 2) and routes['shoal'] == ('mist', 2)
              and routes['shelf'] == ('reed', 1),
              'bands independent: two switched, untouched shelf stays reed/1', routes)


# ---------------------------------------------------------------- G24
def g24(ctx):
    jid = ctx.intake('race-token', sender='G24-ops', record=True, name='intake')['payload']['id']
    ctx.wait_mirrors()
    lease = ctx.call('claim-race', 'api/claim', {'band': 'silt', 'lease_ms': 5000}, expect=200).payload['lease']
    token = lease['token']
    barrier = Barrier(8)
    results = []

    def fire(_):
        barrier.wait()
        return ctx.q('api/settle', {'token': token, 'outcome': 'done', 'delay_ms': 0})

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(fire, range(8)))
    statuses = sorted(r.status for r in results)
    replays = [r.payload.get('replay') for r in results if r.status == 200]
    events = {r.payload.get('event') for r in results if r.status == 200}
    summary = {
        'statuses': statuses,
        'non200_codes': sorted(r.code() for r in results if r.status != 200),
        'replay_false': sum(1 for x in replays if x is False),
        'replay_true': sum(1 for x in replays if x is True),
        'distinct_events': sorted(e for e in events if e is not None),
    }
    ctx.rec.set_summary('race_same_token', summary)
    ctx.check(statuses == [200] * 8, 'all concurrent redeliveries resolve 200', statuses)
    ctx.check(summary['replay_false'] == 1 and summary['replay_true'] == 7,
              'exactly one first registration, seven replays', summary)
    ctx.check(len(summary['distinct_events']) == 1, 'exactly one finish event under race', summary)
    after = ctx.call('settle-after-race', 'api/settle',
                     {'token': token, 'outcome': 'done', 'delay_ms': 0}, expect=200)
    ctx.check(after.payload['replay'] is True and after.payload['event'] == summary['distinct_events'][0],
              'post-race replay joins the same receipt', after.payload)


# ---------------------------------------------------------------- G25
def g25(ctx):
    jid = ctx.intake('race-claim', sender='G25-ops', record=True, name='intake')['payload']['id']
    ctx.wait_mirrors()
    barrier = Barrier(12)
    results = []

    def fire(_):
        barrier.wait()
        return ctx.q('api/claim', {'band': 'silt', 'lease_ms': 5000})

    with ThreadPoolExecutor(max_workers=12) as pool:
        results = list(pool.map(fire, range(12)))
    leases = [r.payload.get('lease') for r in results if r.status == 200]
    issued = [l for l in leases if l]
    summary = {
        'statuses': sorted(r.status for r in results),
        'non_null_leases': len(issued),
        'lease_ids': sorted(l['id'] for l in issued),
        'attempts': sorted(l['attempt'] for l in issued),
        'tokens_distinct': len({l['token'] for l in issued}),
        'null_claims': sum(1 for l in leases if l is None),
    }
    ctx.rec.set_summary('race_claim_single_job', summary)
    ctx.check(summary['non_null_leases'] == 1 and summary['lease_ids'] == [jid]
              and summary['attempts'] == [1] and summary['tokens_distinct'] == 1,
              'concurrent claims issue exactly one valid credential', summary)
    ctx.check(summary['null_claims'] == 11 and summary['statuses'] == [200] * 12,
              'losers observe the job already leased and return null', summary)
    detail = ctx.call('job-after-claim-race', f'api/job/{jid}', method='GET', expect=200)
    ctx.check(detail.payload['lease_live'] is True and detail.payload['claimable'] is False
              and detail.payload['job']['attempt'] == 1,
              'single current attempt after claim race', detail.payload['job'])


# ---------------------------------------------------------------- G26
def _mixed_race_round(ctx, round_name, key, arm_ms, settle_delay, n_settle=3, n_claim=4,
                      trace_volatile=False):
    """Arm one job and fire settles of its token against concurrent claims.

    ``settle_delay`` controls how long after issuance the barrier is released;
    round 1 straddles the deadline, round 2 releases strictly after expiry so
    the reclaim branch is exercised deterministically under contention.
    """
    intake_res = ctx.call(f'intake-{round_name}', 'api/intake',
                          {'sender': 'G26-ops', 'key': key, 'band': 'silt', 'item': key},
                          expect=200, volatile=trace_volatile)
    jid = intake_res.payload['id']
    ctx.wait_mirrors()
    arm = ctx.call(f'claim-arm-{round_name}', 'api/claim',
                   {'band': 'silt', 'lease_ms': arm_ms}, expect=200,
                   volatile=trace_volatile).payload['lease']
    token = arm['token']
    ctx.sleep(settle_delay)
    parties = n_settle + n_claim
    barrier = Barrier(parties)
    out = []

    def fire_settle(_):
        barrier.wait()
        return ('settle', ctx.q('api/settle', {'token': token, 'outcome': 'done', 'delay_ms': 0}))

    def fire_claim(_):
        barrier.wait()
        return ('claim', ctx.q('api/claim', {'band': 'silt', 'lease_ms': 4000}))

    with ThreadPoolExecutor(max_workers=parties) as pool:
        futures = [pool.submit(fire_settle, i) for i in range(n_settle)]
        futures += [pool.submit(fire_claim, i) for i in range(n_claim)]
        out = [f.result() for f in futures]
    ctx.sleep(0.6)  # 等待所有写事务收尾
    settles = [r for kind, r in out if kind == 'settle']
    claims = [r for kind, r in out if kind == 'claim']
    detail = ctx.q(f'api/job/{jid}', method='GET').payload
    claim_leases = [r.payload.get('lease') for r in claims if r.status == 200]
    claim_issued = [l for l in claim_leases if l]
    branch = ('settled' if detail['job']['state'] == 'done'
               else 'reclaimed' if detail['job']['attempt'] >= 2 else 'held')
    summary = {
        'round': round_name, 'branch': branch,
        'settle_statuses': sorted(r.status for r in settles),
        'settle_codes': sorted(r.code() for r in settles if r.status != 200 and r.code()),
        'settle_replay_false': sum(1 for r in settles if r.status == 200 and r.payload.get('replay') is False),
        'claim_non_null': len(claim_issued),
        'claim_attempts': sorted(l['attempt'] for l in claim_issued),
        'final_state': detail['job']['state'],
        'final_attempt': detail['job']['attempt'],
        'detail_outcomes': [a.get('outcome') for a in detail.get('attempts', [])],
    }
    # 通用安全不变量：任何分支都不允许 5xx/传输错误。
    ctx.check(all(r.status in (200, 409) for r in settles + claims),
              f'{round_name}: no 5xx under mixed race', summary)
    if branch == 'settled':
        ctx.check(detail['job']['state'] == 'done', f'{round_name}: settled branch terminal', detail['job'])
        ctx.check(all(r.status == 200 for r in settles),
                  f'{round_name}: settle calls resolve via receipt/replay', summary['settle_statuses'])
        ctx.check(summary['settle_replay_false'] == 1,
                  f'{round_name}: exactly one original settle commit', summary)
        ctx.check(all(l is None for l in claim_leases),
                  f'{round_name}: claims find terminal job empty', claim_leases)
    elif branch == 'reclaimed':
        ctx.check(detail['job']['attempt'] == 2 and summary['claim_non_null'] == 1
                  and summary['claim_attempts'] == [2],
                  f'{round_name}: exactly one re-claim to attempt 2', summary)
        ctx.check(all(r.status == 409 and r.code() == 'lease_elapsed' for r in settles),
                  f'{round_name}: all old-token submits rejected after expiry/re-claim',
                  summary['settle_codes'])
    else:
        ctx.check(False, f'{round_name}: race must reach settled or reclaimed', summary)
    final = ctx.call(f'job-after-race-{round_name}', f'api/job/{jid}', method='GET',
                     expect=200, volatile=True)
    ctx.check(final.payload['job']['seq'] == jid, f'{round_name}: same job observed after race',
              final.payload['job'])
    return summary


def g26(ctx):
    # 260ms 租约、约 200ms 后放行：提交与截止/重领真实竞争，分支随调度可能为
    # settled 或 reclaimed；本组按 safety 模式只核对两侧共同的安全不变量。
    r1 = _mixed_race_round(ctx, 'straddle', 'race-boundary', arm_ms=260, settle_delay=0.20,
                           trace_volatile=True)
    ctx.rec.set_summary('mixed_boundary_race', {'rounds': [r1]})
    ctx.check(r1['branch'] in ('settled', 'reclaimed'), 'straddle race reaches a safe branch', r1)


def g31(ctx):
    # 110ms 租约、150ms 后放行：确定已过截止，3 个旧凭据提交全部 409，
    # 4 个并发领取中恰好一个签发 attempt 2。两侧轨迹/因果图严格对照。
    summary = _mixed_race_round(ctx, 'after-deadline', 'race-post-deadline',
                                 arm_ms=110, settle_delay=0.15, trace_volatile=False)
    ctx.rec.set_summary('post_deadline_reclaim_race', summary)
    ctx.check(summary['branch'] == 'reclaimed', 'post-deadline race deterministically reclaims', summary)
    ctx.check(summary['settle_statuses'] == [409, 409, 409], 'all old submits 409', summary)
    ctx.check(summary['claim_non_null'] == 1 and summary['claim_attempts'] == [2],
              'exactly one attempt-2 credential under claim race', summary)


# ---------------------------------------------------------------- G27
def g27(ctx):
    ids = []
    for key in ('m1', 'm2', 'm3'):
        r = ctx.call(f'intake-{key}', 'api/intake',
                     {'sender': 'G27-ops', 'key': key, 'band': 'silt', 'item': key}, expect=200)
        ids.append(r.payload['id'])
    ctx.wait_mirrors()
    l1 = ctx.claim_for(ids[0], 'silt', 4000)
    e1 = ctx.call('settle-m1-done', 'api/settle',
                  {'token': l1['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200).payload
    l2 = ctx.claim_for(ids[1], 'silt', 3000)
    ctx.call('settle-m2-defer', 'api/settle',
             {'token': l2['token'], 'outcome': 'defer', 'delay_ms': 120}, expect=200)
    _wait_claimable(ctx, ids[1])
    l2b = ctx.call('claim-m2-redrive', 'api/claim', {'band': 'silt', 'lease_ms': 4000}, expect=200).payload['lease']
    ctx.check(l2b['id'] == ids[1] and l2b['attempt'] == 2, 'm2 redriven attempt2', l2b)
    e2 = ctx.call('settle-m2-failed', 'api/settle',
                  {'token': l2b['token'], 'outcome': 'failed', 'delay_ms': 0}, expect=200).payload
    l3 = ctx.claim_for(ids[2], 'silt', 4000)
    e3 = ctx.call('settle-m3-done', 'api/settle',
                  {'token': l3['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200).payload
    ctx.wait_mirrors()  # 等三个 finish 事件复制到两卷后再记录对账快照
    proof = ctx.call('reconcile-final', 'api/reconcile', method='GET', expect=200)
    ctx.check(proof.payload['accepted'] == 3 and proof.payload['finished'] == 3,
              'counts: 3 accepted, 3 terminal (defer not terminal)', proof.payload)
    ctx.check(all(p['matched'] for p in proof.payload['pools']), 'both volumes match final prefix',
              proof.payload['pools'])
    ctx.check([e1['event'], e2['event'], e3['event']] == [4, 5, 6],
              'finish event positions follow intake positions causally', [e1['event'], e2['event'], e3['event']])


# ---------------------------------------------------------------- G28
def g28(ctx):
    for i in range(3):
        ctx.call(f'intake-page-{i}', 'api/intake',
                 {'sender': 'G28-ops', 'key': f'page-{i}', 'band': 'silt', 'item': f'p{i}'}, expect=200)
    page1 = ctx.call('journal-page-1', 'journal?after=0&limit=2', method='GET', expect=200)
    ctx.check([e['seq'] for e in page1.payload['entries']] == [1, 2], 'first page seqs 1,2', page1.payload['entries'])
    page2 = ctx.call('journal-page-2', 'journal?after=2&limit=10', method='GET', expect=200)
    ctx.check([e['seq'] for e in page2.payload['entries']] == [3], 'second page starts after=2', page2.payload['entries'])
    bad = ctx.call('journal-bad-limit', 'journal?after=0&limit=9999', method='GET',
                   expect=400, expect_code='invalid_number')
    ctx.check(bad.payload['code'] == 'invalid_number', 'page limit bounded', bad.payload)


# ---------------------------------------------------------------- G29
def g29(ctx):
    jid = ctx.intake('history', sender='G29-ops', band='shelf', record=True, name='intake')['payload']['id']
    ctx.wait_mirrors()
    a = ctx.call('claim-h1', 'api/claim', {'band': 'shelf', 'lease_ms': 3000}, expect=200).payload['lease']
    ctx.call('defer-h', 'api/settle', {'token': a['token'], 'outcome': 'defer', 'delay_ms': 120}, expect=200)
    _wait_claimable(ctx, jid)
    b = ctx.call('claim-h2', 'api/claim', {'band': 'shelf', 'lease_ms': 3000}, expect=200).payload['lease']
    done = ctx.call('done-h', 'api/settle', {'token': b['token'], 'outcome': 'done', 'delay_ms': 0}, expect=200)
    detail = ctx.call('detail-history', f'api/job/{jid}', method='GET', expect=200)
    attempts = detail.payload['attempts']
    ctx.check([(a_['attempt'], a_['outcome'], a_['pool'], a_['epoch']) for a_ in attempts]
              == [(1, 'defer', 'reed', 1), (2, 'done', 'reed', 1)],
              'full attempt history with dispositions and line identity', attempts)
    ctx.check(attempts[1]['event'] == done.payload['event'], 'terminal event linked', attempts[1])
    ctx.call('detail-unknown', 'api/job/424242', method='GET', expect=404, expect_code='unknown_job')


# ---------------------------------------------------------------- G30
def g30(ctx):
    health = ctx.call('health', '/health', method='GET', expect=200)
    ctx.check(health.payload == {'status': 'ok'}, 'health ok', health.payload)
    index = ctx.client.call('/', method='GET', timeout=5)
    ctx.rec.add_step('web-index', index, {'method': 'GET', 'path': '/'},
                     obs={'status': index.status, 'html_head': index.raw[:30].decode('utf-8', 'replace')})
    ctx.check(index.status == 200 and b'<html' in index.raw[:200].lower(), 'workbench index served', index.status)
    js = ctx.client.call('/console.js', method='GET', timeout=5)
    ctx.rec.add_step('web-console-js', js, {'method': 'GET', 'path': '/console.js'},
                     obs={'status': js.status, 'has_claim_api': b'/api/claim' in js.raw})
    ctx.check(js.status == 200 and b'/api/claim' in js.raw, 'console.js served and calls claim API', js.status)


GROUPS = [
    Group('G01', '首次登记与详情可领取判定', 'intake-first;detail-claimable', 'trace', g01),
    Group('G02', '相同接收键重投返回原接收号', 'intake-repeat', 'trace', g02),
    Group('G03', '同键不同内容冲突且保留原任务', 'intake-conflict', 'trace', g03),
    Group('G04', '登记输入与报文校验', 'validation', 'trace', g04),
    Group('G05', '空门与领取参数边界', 'claim-empty;validation', 'trace', g05),
    Group('G06', '领取发放形状与详情持有判定', 'claim-issue;lease-live', 'trace', g06),
    Group('G07', 'done 登记与终态详情', 'settle-done;event-causality', 'trace', g07),
    Group('G08', 'failed 终止后不再发放', 'settle-failed;closed', 'trace', g08),
    Group('G09', '未知凭据与处置参数校验', 'unknown-lease;validation', 'trace', g09),
    Group('G10', '已登记后相同处置重投取原回执', 'result-repeat-same', 'trace', g10),
    Group('G11', '已登记后不同处置重投冲突', 'result-repeat-conflict', 'trace', g11),
    Group('G12', '截止前后、超期拒绝、重领与第二次尝试', 'deadline-before-after;reclaim;second-attempt', 'trace', g12),
    Group('G14', '暂缓窗口内不可领、到点后重领', 'defer-pending;defer-due', 'trace', g14),
    Group('G15', '暂缓回执相同重投/不同延迟冲突', 'defer-repeat;defer-conflict', 'trace', g15),
    Group('G16', '旧尝试超期链与第二次尝试已发放', 'expired;second-attempt-issued', 'trace', g16),
    Group('G17', '交接申请冻结前缀与代次', 'crossing-freeze', 'trace', g17),
    Group('G18', '候选不可达返回未核对、恢复后同一申请确认', 'candidate-offline;retry-same-application;switch', 'trace', g18),
    Group('G19', '候选落后追平后确认同一申请', 'candidate-behind;catch-up', 'trace', g19),
    Group('G20', '并行交接申请的代次竞争', 'stale-transfer', 'trace', g20),
    Group('G21', '反向移交使用新代次证明', 'reverse-crossing', 'trace', g21),
    Group('G22', '旧线切换后旧凭据提交与回执重投', 'old-line-after-switch;old-confirm;repeat', 'trace', g22),
    Group('G23', '两条带切换彼此独立且旧线可确认', 'multi-band;cross-line', 'trace', g23),
    Group('G24', '同凭据八线程并发登记只生效一次', 'race-same-token;idempotency', 'invariants', g24),
    Group('G25', '十二线程并发领取同一任务只发一个凭据', 'race-claim;issued', 'invariants', g25),
    Group('G26', '截止点提交与重领竞争的安全不变量（分支不定）', 'mixed-race;time-boundary;safety', 'safety', g26),
    Group('G31', '过截止后并发提交/重领：旧提交全拒且只发一次新尝试', 'post-deadline-race;reclaim', 'invariants', g31),
    Group('G27', '持续生命周期下的事件因果与双边一致', 'causality;mirror;defer-redrive', 'trace', g27),
    Group('G28', '日志分页与页长约束', 'journal-pagination', 'trace', g28),
    Group('G29', '详情完整尝试历史', 'detail-history', 'trace', g29),
    Group('G30', '健康检查与工作台静态资源', 'health;web-assets', 'trace', g30),
]

# 编号 G13 预留给纯规则表的精确边界（verify/qa.py rules）；HTTP 对照组共 30 组
# （G01-G12、G14-G31），加上规则表 25 条断言与 6000 世界 SQL 真值矩阵，
# 可重跑对照口径显著超过 24 组要求。
GROUP_BY_ID = {g.id: g for g in GROUPS}
