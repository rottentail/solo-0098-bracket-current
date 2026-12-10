"""Phase 0: 独立核对统一裁决规则（不启动服务）。

两部分：
1. 显式时间/事实的裁决表：逐条断言 lifecycle 的四类判断（领取资格、回执重投、
   旧尝试超期、重领）与边界口径；
2. SQL 谓词 vs Python 真值表的随机事实矩阵：证明领取候选 SQL 与详情使用的
   ``claim_verdict`` 是同一条规则，而不是两处各自维护的近似实现。
"""
import random
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

from current import lifecycle as L  # noqa: E402

FAILURES = []
CHECKS = 0


def check(condition, name, detail=''):
    global CHECKS
    CHECKS += 1
    if not condition:
        FAILURES.append(f'{name}: {detail}')


def row(**kw):
    return kw


def rule_table():
    # ---- 领取资格：显式 now 边界 ---------------------------------------
    v = L.claim_verdict(row(state='ready', ready_at=1000), None, 999)
    check(not v.claimable and v.reason == L.DEFERRED_PENDING, 'ready before ready_at 不可领', v)
    v = L.claim_verdict(row(state='ready', ready_at=1000), None, 1000)
    check(v.claimable and v.reason == L.READY_DUE, 'ready at ready_at 即可领（>=）', v)
    v = L.claim_verdict(row(state='ready', ready_at=1000), None, 5000)
    check(v.claimable and v.reason == L.READY_DUE, 'ready after ready_at 可领', v)

    lease = row(deadline=2000, attempt=1)
    v = L.claim_verdict(row(state='leased', attempt=1), lease, 1999)
    check(not v.claimable and v.live and v.reason == L.LEASE_LIVE, 'leased before deadline 持有中', v)
    v = L.claim_verdict(row(state='leased', attempt=1), lease, 2000)
    check(v.claimable and not v.live and v.reason == L.LEASE_EXPIRED,
          'leased at deadline 即超期可重领（now>=deadline）', v)
    v = L.claim_verdict(row(state='leased', attempt=1), lease, 2001)
    check(v.claimable and v.reason == L.LEASE_EXPIRED, 'leased after deadline 可重领', v)

    for state in ('done', 'failed'):
        v = L.claim_verdict(row(state=state, attempt=1), lease, 12345)
        check(not v.claimable and not v.live and v.reason == L.TERMINAL,
              f'{state} 终态永不发放', v)

    v = L.claim_verdict(row(state='leased', attempt=1), None, 100)
    check(not v.claimable and v.reason == L.MISSING_CURRENT_LEASE, 'leased 缺当前租约防御', v)

    # ---- 结果登记：既有回执优先 -----------------------------------------
    lease1 = row(token='t1', job=7, pool='reed', epoch=1, attempt=1, deadline=10000)
    job_leasing = row(seq=7, state='leased', attempt=1)
    decision_done = row(token='t1', outcome='done', delay=0, committed=1, event=9)

    v = L.settle_verdict(lease=lease1, job=job_leasing, decision=decision_done,
                         outcome='done', delay=0, now=5000)
    check(v.kind == L.REPLAY_SAME and v.status == 200 and v.replay is True,
          '相同回执重投 -> replay_same 200', v)
    v = L.settle_verdict(lease=lease1, job=job_leasing, decision=decision_done,
                         outcome='failed', delay=0, now=5000)
    check(v.kind == L.REPLAY_CONFLICT and v.status == 409 and v.code == 'outcome_conflict',
          '不同处置 -> outcome_conflict（即使凭据已过期也先认回执）', v)

    decision_defer = row(token='t2', outcome='defer', delay=300, committed=1, event=None)
    lease2 = row(token='t2', job=8, pool='mist', epoch=2, attempt=1, deadline=99999)
    job8 = row(seq=8, state='ready', attempt=1, ready_at=5000)
    v = L.settle_verdict(lease=lease2, job=job8, decision=decision_defer,
                         outcome='defer', delay=300, now=100)
    check(v.kind == L.REPLAY_SAME, '暂缓回执按 (outcome,delay) 同稿重投', v)
    v = L.settle_verdict(lease=lease2, job=job8, decision=decision_defer,
                         outcome='defer', delay=301, now=100)
    check(v.kind == L.REPLAY_CONFLICT, '暂缓不同 delay 也算冲突', v)

    # ---- 无回执：新鲜度三分流，统一 wire code ---------------------------
    v = L.settle_verdict(lease=None, job=None, decision=None, outcome='done', delay=0, now=1)
    check(v.kind == 'reject' and v.status == 404 and v.code == 'unknown_lease',
          '找不到凭据 404 unknown_lease', v)

    fresh = row(token='t3', job=9, pool='reed', epoch=1, attempt=2, deadline=10000)
    job9_current = row(seq=9, state='leased', attempt=2)
    v = L.settle_verdict(lease=fresh, job=job9_current, decision=None,
                         outcome='done', delay=0, now=9999)
    check(v.kind == L.ACCEPT and v.status == 200 and v.reason == 'committable',
          '当前尝试且未到截止 -> accept', v)
    v = L.settle_verdict(lease=fresh, job=job9_current, decision=None,
                         outcome='done', delay=0, now=10000)
    check(v.kind == 'reject' and v.reason == L.REJECT_EXPIRED and v.code == 'lease_elapsed',
          'now==deadline -> reject_expired / lease_elapsed', v)
    v = L.settle_verdict(lease=fresh, job=job9_current, decision=None,
                         outcome='done', delay=0, now=10001)
    check(v.reason == L.REJECT_EXPIRED, '超过截止 -> reject_expired', v)

    old_attempt = row(token='t-old', job=9, pool='reed', epoch=1, attempt=1, deadline=1_000_000)
    v = L.settle_verdict(lease=old_attempt, job=job9_current, decision=None,
                         outcome='done', delay=0, now=100)
    check(v.kind == 'reject' and v.reason == L.REJECT_SUPERSEDED and v.code == 'lease_elapsed',
          '尝试号落后（第二次尝试已发放）-> reject_superseded', v)

    job9_done = row(seq=9, state='done', attempt=2)
    v = L.settle_verdict(lease=old_attempt, job=job9_done, decision=None,
                         outcome='done', delay=0, now=100)
    check(v.reason == L.REJECT_CLOSED and v.code == 'lease_elapsed',
          '任务已终止后旧凭据 -> reject_closed', v)

    job9_ready = row(seq=9, state='ready', attempt=2, ready_at=5000)
    v = L.settle_verdict(lease=fresh, job=job9_ready, decision=None,
                         outcome='done', delay=0, now=100)
    check(v.reason == L.REJECT_REQUEUED and v.code == 'lease_elapsed',
          '任务已重回 ready（暂缓重排）-> reject_requeued', v)

    # ---- 事件身份同源 ---------------------------------------------------
    ev = L.finish_event(lease1, 'failed')
    check(ev == {'kind': 'finish', 'job': 7, 'outcome': 'failed', 'attempt': 1,
                 'pool': 'reed', 'epoch': 1}, 'finish event identity from credential', ev)


def sql_matrix(worlds=6000, seed=20261210):
    """Random worlds: compare the SQL predicate with claim_verdict."""
    rng = random.Random(seed)
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.execute('CREATE TABLE jobs(seq INTEGER PRIMARY KEY, band TEXT, state TEXT, ready_at INTEGER, attempt INTEGER)')
    db.execute('CREATE TABLE leases(token TEXT PRIMARY KEY, job INTEGER, pool TEXT, epoch INTEGER, '
               'attempt INTEGER, issued INTEGER, deadline INTEGER)')
    states = ['ready', 'leased', 'done', 'failed']
    mismatches = []
    boundary_hits = 0
    for i in range(worlds):
        state = rng.choice(states)
        now = rng.choice([0, 1, 999, 1000, 1001, 5000, 10_000]) + rng.randint(-2, 2)
        ready_at = rng.choice([0, 999, 1000, 1001, 5000])
        attempt = rng.randint(0, 3)
        db.execute('INSERT INTO jobs VALUES(?,?,?,?,?)', (i, 'silt', state, ready_at, attempt))
        current_lease = None
        if state == 'leased':
            deadline = rng.choice([999, 1000, 1001, 5000])
            boundary_hits += int(now == deadline)
            db.execute('INSERT INTO leases VALUES(?,?,?,?,?,?,?)',
                       (f'tok{i}', i, 'reed', 1, attempt, deadline - 100, deadline))
            current_lease = {'deadline': deadline, 'attempt': attempt}
            # 偶尔再放一条旧尝试租约（连接条件必须只取当前尝试）
            if attempt > 0 and rng.random() < 0.5:
                db.execute('INSERT INTO leases VALUES(?,?,?,?,?,?,?)',
                           (f'old{i}', i, 'reed', 1, attempt - 1, 1, 2))
        elif state == 'ready' and attempt > 0 and rng.random() < 0.5:
            db.execute('INSERT INTO leases VALUES(?,?,?,?,?,?,?)',
                       (f'prev{i}', i, 'reed', 1, attempt, 1, 99999))
            current_lease = {'deadline': 99999, 'attempt': attempt}
        sql_row = db.execute(
            f"""SELECT j.seq AS seq,
                       CASE WHEN {L.CLAIMABLE_SQL} THEN 1 ELSE 0 END AS sql_ok
                FROM jobs j LEFT JOIN leases l ON l.job=j.seq AND l.attempt=j.attempt
                WHERE j.seq=?""", (now, now, i)).fetchone()
        py = L.claim_verdict({'state': state, 'ready_at': ready_at, 'attempt': attempt},
                             current_lease, now)
        if bool(sql_row['sql_ok']) != py.claimable:
            mismatches.append((i, state, ready_at, attempt, now, current_lease,
                               sql_row['sql_ok'], py.reason))
    check(not mismatches, f'SQL 谓词与 Python 裁决在 {worlds} 个随机世界一致（边界命中 {boundary_hits}）',
          mismatches[:5])

    # 端到端候选 SQL：最早可领取编号 + 前缀上限 + 排序。
    db2 = sqlite3.connect(':memory:')
    db2.row_factory = sqlite3.Row
    db2.executescript('''
    CREATE TABLE jobs(seq INTEGER PRIMARY KEY, band TEXT, state TEXT, ready_at INTEGER, attempt INTEGER, item TEXT);
    CREATE TABLE leases(token TEXT PRIMARY KEY, job INTEGER, pool TEXT, epoch INTEGER,
                        attempt INTEGER, issued INTEGER, deadline INTEGER);
    ''')
    # seq1 ready due; seq2 leased expired; seq3 ready future; seq4 done; seq5 ready due but beyond head
    db2.execute("INSERT INTO jobs VALUES(1,'silt','ready',100,0,'a')")
    db2.execute("INSERT INTO jobs VALUES(2,'silt','leased',0,1,'b')")
    db2.execute("INSERT INTO leases VALUES('t2',2,'reed',1,1,0,50)")
    db2.execute("INSERT INTO jobs VALUES(3,'silt','ready',9999,1,'c')")
    db2.execute("INSERT INTO jobs VALUES(4,'silt','done',0,1,'d')")
    db2.execute("INSERT INTO jobs VALUES(5,'silt','ready',100,0,'e')")
    row = db2.execute(L.CLAIM_CANDIDATE_SQL, ('silt', 4, 1000, 1000)).fetchone()
    check(row is not None and row['seq'] == 1, 'candidate picks earliest due job within prefix head=4',
          dict(row) if row else None)
    row = db2.execute(L.CLAIM_CANDIDATE_SQL, ('silt', 1, 1000, 1000)).fetchone()
    check(row is not None and row['seq'] == 1, 'prefix head=1 still picks seq1', dict(row) if row else None)
    row = db2.execute(L.CLAIM_CANDIDATE_SQL, ('silt', 5, 10, 1000)).fetchone()
    check(row is not None and row['seq'] == 2, 'at now=10 only expired leased seq2 qualifies (seq1 due_at100)',
          dict(row) if row else None)


def run():
    rule_table()
    sql_matrix()
    print(f'[rules] {CHECKS} 条裁决/矩阵断言，失败 {len(FAILURES)}')
    for failure in FAILURES:
        print('  FAIL', failure)
    return 0 if not FAILURES else 1


if __name__ == '__main__':
    raise SystemExit(run())
