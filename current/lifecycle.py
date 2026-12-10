"""汐签 · 领取与结果登记的唯一生命周期裁决（业务规则收拢处）。

值守在调整截止与重试口径前，需要一套可以脱离 HTTP、脱离数据库独立核对的规则。
本模块只做一件事：给定**显式的毫秒时间 ``now``** 与调用方在同一持久事务内
**已经读到的事实**（任务、当前尝试租约、该凭据上的既有决定），分别裁决四件事：

1. 领取资格 ``claim_verdict`` —— 任务此刻是否可被领取
   （新登记 / 暂缓到点 / 持有中 / 旧尝试超期可重领 / 已终止）；
2. 既有回执重投 ``settle_verdict`` 的 ``replay_same`` / ``replay_conflict``
   —— 同凭据已登记结果时，同处置返回原回执，不同处置冲突；
3. 旧尝试超期 ``settle_verdict`` 的 ``reject_expired`` / ``reject_superseded``
   / ``reject_closed`` —— 无回执的旧凭据为何不能再登记；
4. 重领条件 —— 只有 ``claim_verdict`` 判定 ``lease_expired`` 的任务才会由
   ``lease_store.issue`` 签发 ``attempt+1`` 的新凭据。

三个真实入口（``POST /api/claim``、``POST /api/settle``、
``GET /api/job/{id}``）都调用本模块；领取 SQL 的可领取谓词
（``CLAIMABLE_SQL``）与 Python 真值表（``claim_verdict``）是同一张规则表的
关系/过程两种写法，``verify/qa.py rules`` 会用随机事实矩阵交叉核对二者。

本模块不导入任何持久层或 HTTP 层，因此规则可以被直接构造事实来重放。
时间一律由调用方以 ``clock.milliseconds()`` 显式传入；边界口径与重构前一致：
租约在 ``now < deadline`` 时有效，``now == deadline`` 即失效；
``ready_at <= now`` 即可领取。
"""
from __future__ import annotations

from dataclasses import dataclass

# ---- 领取资格的细粒度裁决原因 -------------------------------------------
READY_DUE = 'ready_due'                  # state=ready 且已到 ready_at：可领取
DEFERRED_PENDING = 'deferred_pending'    # state=ready 但暂缓时刻未到：不可领
LEASE_LIVE = 'lease_live'                # state=leased 且当前凭据未过截止：持有中
LEASE_EXPIRED = 'lease_expired'          # state=leased 但当前凭据已过截止：可重领
TERMINAL = 'terminal'                    # done/failed：终态，不再发放
MISSING_CURRENT_LEASE = 'missing_current_lease'  # 防御：leased 却无当前尝试租约
UNKNOWN_STATE = 'unknown_state'

# ---- 结果登记裁决种类 ---------------------------------------------------
ACCEPT = 'accept'                        # 事实齐全且凭据有效：提交新结果
REPLAY_SAME = 'replay_same'              # 既有回执且处置完全相同：返回原回执
REPLAY_CONFLICT = 'replay_conflict'      # 既有回执但处置不同：409
REJECT_UNKNOWN_LEASE = 'unknown_lease'   # 找不到凭据：404
REJECT_CLOSED = 'reject_closed'          # 任务已终止（或离开 leased）：409 lease_elapsed
REJECT_REQUEUED = 'reject_requeued'      # 任务已回到 ready（暂缓重排）：409
REJECT_SUPERSEDED = 'reject_superseded'  # 凭据尝试号落后于任务当前尝试：409
REJECT_EXPIRED = 'reject_expired'        # 凭据到达/越过截止时刻：409

ELAPSED_CODE = 'lease_elapsed'
CONFLICT_CODE = 'outcome_conflict'
UNKNOWN_LEASE_CODE = 'unknown_lease'

#: 领取候选查询中的可领取谓词（参数顺序：now, now）。
#: 连接 ``leases l ON l.job=j.seq AND l.attempt=j.attempt`` 取的正是
#: ``lease_store.current`` 所取的“任务当前尝试租约”。
CLAIMABLE_SQL = """
((j.state = 'ready' AND j.ready_at <= ?)
 OR (j.state = 'leased' AND l.deadline <= ?))
""".strip()

#: 领取候选 SQL：最早可领取接收编号 + 当前线路卷已落盘前缀上限 + 统一谓词。
#: 参数顺序：band, visible_head, now, now。
CLAIM_CANDIDATE_SQL = f"""
SELECT j.*, l.deadline AS current_deadline, l.attempt AS current_attempt
FROM jobs j
LEFT JOIN leases l ON l.job = j.seq AND l.attempt = j.attempt
WHERE j.band = ? AND j.seq <= ? AND {CLAIMABLE_SQL}
ORDER BY j.seq ASC
LIMIT 1
""".strip()


def field(row, name, default=None):
    """Read a column from sqlite3.Row / dict / None without raising."""
    if row is None:
        return default
    try:
        return row[name]
    except (IndexError, KeyError, TypeError):
        return default


def lease_is_live(lease, now):
    """租约在显式时刻 ``now`` 是否仍有效（截止点本身即失效）。"""
    deadline = field(lease, 'deadline')
    return deadline is not None and now < deadline


@dataclass(frozen=True)
class ClaimVerdict:
    """领取资格裁决结果。

    ``claimable`` 是对外统一口径（详情 ``claimable`` 与领取候选同源）；
    ``live`` 是“当前未失效租约”口径（详情 ``lease_live``）；
    ``reason`` 是可独立核对的细粒度原因。
    """

    claimable: bool
    live: bool
    reason: str

    def as_dict(self):
        return {'claimable': self.claimable, 'lease_live': self.live, 'claim_reason': self.reason}


def claim_verdict(job, current_lease, now):
    """对一个任务及其**当前尝试租约**做领取资格裁决。

    规则真值表（与重构前三处内联判断逐条等价）：

    * ``ready`` 且 ``ready_at <= now``            -> 可领取（首次登记/暂缓到点）；
    * ``ready`` 且 ``ready_at >  now``           -> 暂缓窗口内不可领取；
    * ``leased`` 且当前租约 ``deadline > now``    -> 凭据持有中，不可重复领取；
    * ``leased`` 且当前租约 ``deadline <= now``   -> 旧尝试超期，可重领（签发新尝试）；
    * ``done`` / ``failed``                       -> 终态，永不重发。
    """
    state = field(job, 'state')
    if state == 'ready':
        if now >= field(job, 'ready_at', 0):
            return ClaimVerdict(True, False, READY_DUE)
        return ClaimVerdict(False, False, DEFERRED_PENDING)
    if state == 'leased':
        deadline = field(current_lease, 'deadline')
        if deadline is None:
            return ClaimVerdict(False, False, MISSING_CURRENT_LEASE)
        if now < deadline:
            return ClaimVerdict(False, True, LEASE_LIVE)
        return ClaimVerdict(True, False, LEASE_EXPIRED)
    if state in ('done', 'failed'):
        return ClaimVerdict(False, False, TERMINAL)
    return ClaimVerdict(False, False, UNKNOWN_STATE)


def is_claimable(job, current_lease, now):
    return claim_verdict(job, current_lease, now).claimable


@dataclass(frozen=True)
class SettleVerdict:
    """结果登记裁决结果。

    ``kind`` 为 ``accept`` / ``replay_same`` / ``replay_conflict`` / ``reject``；
    ``status`` 与 ``code`` 是入口应返回的 HTTP 状态与错误码（保持重构前报文）。
    """

    kind: str
    reason: str
    status: int = 200
    code: str | None = None
    replay: bool = False

    @property
    def accepted(self):
        return self.kind == ACCEPT

    @property
    def is_replay(self):
        return self.kind == REPLAY_SAME


def settle_verdict(*, lease, job, decision, outcome, delay, now):
    """裁决一次 ``POST /api/settle`` 应如何处理。

    事实必须全部来自同一个写事务内、加锁之后的读取（见 disposition.settle），
    因此本函数看到的 ``now`` 与事实集合在裁决瞬间是一致的，提交与状态变化竞争
    由 ``BEGIN IMMEDIATE`` 串行化保住。

    优先级与重构前实现完全一致：先认既有回执（同处置重投/冲突），再判凭据
    新鲜度（任务状态 -> 尝试号代次 -> 截止时刻），任一不满足统一映射为
    ``409 lease_elapsed``，但 ``reason`` 保留可独立核对的分流原因。
    """
    if lease is None:
        return SettleVerdict('reject', REJECT_UNKNOWN_LEASE, 404, UNKNOWN_LEASE_CODE)

    if decision is not None:
        same = (field(decision, 'outcome') == outcome
                and field(decision, 'delay') == delay)
        if same:
            return SettleVerdict(REPLAY_SAME, 'receipt_replay', 200, None, True)
        return SettleVerdict(REPLAY_CONFLICT, CONFLICT_CODE, 409, CONFLICT_CODE)

    state = field(job, 'state')
    if job is None or state != 'leased':
        if state in ('done', 'failed'):
            reason = REJECT_CLOSED
        elif state == 'ready':
            reason = REJECT_REQUEUED
        else:
            reason = 'job_not_leased'
        return SettleVerdict('reject', reason, 409, ELAPSED_CODE)

    if field(lease, 'attempt') != field(job, 'attempt'):
        return SettleVerdict('reject', REJECT_SUPERSEDED, 409, ELAPSED_CODE)

    deadline = field(lease, 'deadline')
    if deadline is None or now >= deadline:
        return SettleVerdict('reject', REJECT_EXPIRED, 409, ELAPSED_CODE)

    return SettleVerdict(ACCEPT, 'committable', 200)


def finish_event(lease, outcome):
    """构造终止类处置的日志事件；线路/代次/尝试号一律取自被裁决的凭据。

    这样事件因果（finish 事件记录的 pool/epoch/attempt）与领取时签发的租约
    严格同源，旧线切换后的有效旧凭据仍记旧线旧代次。
    """
    return {
        'kind': 'finish',
        'job': lease['job'],
        'outcome': outcome,
        'attempt': lease['attempt'],
        'pool': lease['pool'],
        'epoch': lease['epoch'],
    }
