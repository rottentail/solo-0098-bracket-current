"""存量请求与原凭据兼容性演练。

用**基线代码**启动一套栈并播种真实持久状态：未过期的旧线长凭据、已登记的
done 回执、已超期凭据 + 第二次尝试凭据、一次已激活的跨线代次；随后停止基线、
检查点并复制三个 SQLite 卷，用**重构代码**在同一份数据上启动，验证：

* 旧请求在 GET /api/state 与 GET /api/job/{id} 中可读，代次/尝试历史不变；
* 基线签发的未过期原凭据仍可由重构后的统一裁决成功确认，并可同稿重投；
* 基线已登记回执重投返回原事件，不同处置仍冲突；
* 基线时代的超期凭据仍被拒、其第二次凭据可正常登记；
* 重构后的新请求在旧日志链之后继续追加，哈希链跨升级连续，双边卷一致。
"""
import json
import shutil
import sqlite3
import time
from datetime import datetime
from pathlib import Path

from lab.stack import Stack
from lab.context import Ctx
from lab.causal import collect_graph

VERIFY_DIR = Path(__file__).resolve().parents[1]
WORKSPACE = VERIFY_DIR.parent
REPORTS_DIR = VERIFY_DIR / 'reports'
BASELINE_ROOT = VERIFY_DIR / 'snapshots-baseline'
QA_HOME = Path(__import__('os').environ.get('BRACKET_QA_HOME', '/tmp/bracket-qa'))


def checkpoint_sqlite(home):
    for db_path in Path(home).glob('*.sqlite'):
        db = sqlite3.connect(str(db_path), timeout=10)
        try:
            db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
            db.execute('PRAGMA integrity_check')
            db.commit()
        finally:
            db.close()


def seed_legacy(root):
    home = root / 'legacy-home'
    stack = Stack('compat-legacy', BASELINE_ROOT, home, run_dir=root / 'legacy-stack')
    stack.start(timeout=30)
    ctx = Ctx('COMPAT', 'legacy', stack.clients['desk'], stack)
    facts = {}
    try:
        # 1) 未过期旧线长凭据（silt，始终 reed/1）。
        j_live = ctx.intake('legacy-live', 'silt', sender='compat-legacy-ops')['payload']['id']
        ctx.wait_mirrors()
        live = ctx.claim_for(j_live, 'silt', 15000)
        facts['live'] = {'job': j_live, 'token': live['token'], 'attempt': live['attempt'],
                         'pool': live['pool'], 'epoch': live['epoch']}

        # 2) 已登记 done 回执（shelf），保留原凭据与事件。
        j_done = ctx.intake('legacy-done', 'shelf', sender='compat-legacy-ops')['payload']['id']
        ctx.wait_mirrors()
        done_lease = ctx.claim_for(j_done, 'shelf', 4000)
        done_receipt = ctx.settle(done_lease['token'], 'done', 0)
        facts['done'] = {'job': j_done, 'token': done_lease['token'], 'event': done_receipt.payload['event'],
                         'committed': done_receipt.payload['committed']}

        # 3) 超期链：短租约过期 -> 旧凭据被拒 -> 第二次尝试长凭据（升级后仍有效）。
        j_exp = ctx.intake('legacy-expired', 'shelf', sender='compat-legacy-ops')['payload']['id']
        ctx.wait_mirrors()
        old_exp = ctx.claim_for(j_exp, 'shelf', 110)
        ctx.wait_until(lambda: ctx.job(j_exp).payload.get('claimable'), timeout=6, desc='legacy expiry')
        rejected = ctx.settle(old_exp['token'], 'done', 0)
        assert rejected.status == 409 and rejected.code() == 'lease_elapsed', rejected.payload
        new_exp = ctx.claim_for(j_exp, 'shelf', 15000)
        facts['expired_chain'] = {'job': j_exp, 'old_token': old_exp['token'],
                                  'old_attempt': old_exp['attempt'], 'new_token': new_exp['token'],
                                  'new_attempt': new_exp['attempt']}

        # 4) shoal 跨线已激活：reed/1 -> mist/2，旧长凭据跨切换保留。
        j_cross = ctx.intake('legacy-cross', 'shoal', sender='compat-legacy-ops')['payload']['id']
        ctx.wait_mirrors()
        cross_old = ctx.claim_for(j_cross, 'shoal', 15000)
        cross_req = ctx.make_crossing('shoal', 'mist')
        tid = cross_req.payload['id']
        ctx.wait_mirrors()
        activated = ctx.wait_activate(tid, timeout=12)
        facts['cross'] = {'job': j_cross, 'token': cross_old['token'], 'attempt': cross_old['attempt'],
                          'pool': cross_old['pool'], 'epoch': cross_old['epoch'],
                          'transfer': tid, 'activated': activated['activated'], 'target': activated['target']}
        ctx.wait_mirrors(timeout=15)
        facts['seed_head'] = ctx.journal(limit=1).payload
    finally:
        stack.stop()
    checkpoint_sqlite(home)
    return facts, home


def verify_upgraded(root, legacy_home, facts):
    upgraded_home = root / 'upgraded-home'
    upgraded_home.mkdir(parents=True, exist_ok=True)
    for db_path in legacy_home.glob('*.sqlite'):
        shutil.copy2(db_path, upgraded_home / db_path.name)
    stack = Stack('compat-upgraded', WORKSPACE, upgraded_home, run_dir=root / 'upgraded-stack')
    stack.start(timeout=30)
    checks = []

    def check(cond, name, detail=''):
        checks.append({'name': name, 'ok': bool(cond), 'detail': str(detail)[:500]})
        if not cond:
            raise AssertionError(f'{name}: {detail}')

    ctx = Ctx('COMPAT', 'upgraded', stack.clients['desk'], stack)
    report = {'checks': checks}
    try:
        state = ctx.state().payload
        routes = {r['band']: (r['pool'], r['epoch']) for r in state['routes']}
        check(routes['shoal'] == ('mist', 2), 'legacy crossing generation preserved', routes)
        check(routes['silt'] == ('reed', 1) and routes['shelf'] == ('reed', 1),
              'untouched bands stay reed/1', routes)

        # 旧请求详情可读，历史与未失效租约口径一致。
        live_detail = ctx.job(facts['live']['job']).payload
        check(live_detail['job']['state'] == 'leased'
              and live_detail['job']['attempt'] == facts['live']['attempt'],
              'legacy live job readable with same attempt', live_detail['job'])
        check(live_detail['lease_live'] is True and live_detail['claimable'] is False,
              'baseline long credential still live under refactored rules',
              {'lease_live': live_detail['lease_live'], 'claimable': live_detail['claimable'],
               'reason': live_detail.get('claim_reason')})
        check(live_detail['attempts'][0]['pool'] == facts['live']['pool']
              and live_detail['attempts'][0]['epoch'] == facts['live']['epoch'],
              'legacy lease line identity preserved', live_detail['attempts'])

        # 基线原凭据由重构代码成功确认（旧线 reed/1）。
        live_settle = ctx.settle(facts['live']['token'], 'done', 0)
        check(live_settle.status == 200 and live_settle.payload['replay'] is False
              and live_settle.payload['pool'] == 'reed' and live_settle.payload['epoch'] == 1,
              'baseline credential accepted by refactored settle', live_settle.payload)
        live_replay = ctx.settle(facts['live']['token'], 'done', 0)
        check(live_replay.payload['replay'] is True
              and live_replay.payload['event'] == live_settle.payload['event'],
              'legacy credential receipt redelivers same event', live_replay.payload)
        live_conflict = ctx.settle(facts['live']['token'], 'failed', 0)
        check(live_conflict.status == 409 and live_conflict.code() == 'outcome_conflict',
              'legacy credential conflicting disposition rejected', live_conflict.payload)

        # 基线已登记回执原样重投。
        done_replay = ctx.settle(facts['done']['token'], 'done', 0)
        check(done_replay.status == 200 and done_replay.payload['replay'] is True
              and done_replay.payload['event'] == facts['done']['event'],
              'baseline registered receipt replays original event',
              {'got': done_replay.payload.get('event'), 'seed': facts['done']['event']})
        done_conflict = ctx.settle(facts['done']['token'], 'failed', 0)
        check(done_conflict.status == 409 and done_conflict.code() == 'outcome_conflict',
              'baseline receipt conflict still 409', done_conflict.payload)

        # 超期旧凭据拒绝；基线签发的第二次长凭据可登记。
        old_exp = ctx.settle(facts['expired_chain']['old_token'], 'done', 0)
        check(old_exp.status == 409 and old_exp.code() == 'lease_elapsed',
              'baseline expired token still rejected', old_exp.payload)
        new2 = ctx.settle(facts['expired_chain']['new_token'], 'failed', 0)
        check(new2.status == 200 and new2.payload['replay'] is False,
              'baseline second-attempt credential still committable', new2.payload)

        # 跨线旧凭据在升级后的栈上仍可按旧线确认（与种子切换同代次）。
        cross_settle = ctx.settle(facts['cross']['token'], 'done', 0)
        check(cross_settle.status == 200 and cross_settle.payload['pool'] == 'reed'
              and cross_settle.payload['epoch'] == 1,
              'legacy cross-line old credential confirms on old line after upgrade', cross_settle.payload)

        # 重构后的新请求在旧链之后继续。
        new_intake = ctx.intake('upgrade-new', 'silt', sender='compat-upgraded-ops')
        check(new_intake.status == 200 and new_intake.payload['replay'] is False,
              'refactored intake works on legacy database', new_intake.payload)
        new_id = new_intake.payload['id']
        check(new_id > facts['done']['event'], 'new journal position continues after legacy chain',
              {'new_id': new_id, 'legacy_finish_event': facts['done']['event']})
        ctx.wait_mirrors()
        new_lease = ctx.claim_for(new_id, 'silt', 4000)
        check(new_lease['attempt'] == 1 and new_lease['pool'] == 'reed' and new_lease['epoch'] == 1,
              'refactored claim on upgraded legacy route', new_lease)
        new_done = ctx.settle(new_lease['token'], 'done', 0)
        check(new_done.status == 200, 'refactored settle on upgraded data', new_done.payload)

        proof = ctx.wait_mirrors(timeout=15)
        check(all(p['matched'] for p in proof['pools']), 'both legacy volumes reconcile after upgrade',
              proof['pools'])

        graph = collect_graph(upgraded_home)
        check(not graph['problems'], 'causal graph/invariants clean after upgrade', graph['problems'][:5])
        check(graph['desk']['integrity'] == 'ok', 'desk sqlite integrity ok', graph['desk']['integrity'])
        for role, mirror in graph['mirrors'].items():
            check(mirror['integrity'] == 'ok' and mirror['chain_ok'],
                  f'{role} legacy volume integrity and chain', {'integrity': mirror['integrity'],
                                                                 'chain_ok': mirror['chain_ok']})
        report['graph'] = {
            'journal_events': len(graph['desk']['journal']),
            'jobs': len(graph['desk']['jobs']),
            'leases': len(graph['desk']['leases']),
            'decisions': len(graph['desk']['decisions']),
            'mirror_copied': {r: len(m['copied']) for r, m in graph['mirrors'].items()},
            'desk_tail': graph['desk_tail'],
        }
        report['facts'] = facts
        report['passed'] = True
    finally:
        stack.stop()
    return report


def run_compat():
    run_id = datetime.now().strftime('%Y%m%d-%H%M%S') + '-' + __import__('os').urandom(3).hex()
    root = QA_HOME / 'compat' / run_id
    root.mkdir(parents=True, exist_ok=True)
    print(f'[compat] run={run_id} root={root}')
    facts, legacy_home = seed_legacy(root)
    print('[compat] legacy seed complete:', json.dumps(facts, ensure_ascii=False)[:600])
    report = verify_upgraded(root, legacy_home, facts)
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    out = REPORTS_DIR / 'compat-report.json'
    out.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str))
    md = ['# 存量兼容演练报告', '', f'- run: `{run_id}`',
          f"- 检查项：{len(report['checks'])}，全部通过：{report.get('passed')}", '',
          '| 检查 | 结果 | 细节 |', '| --- | --- | --- |']
    for c in report['checks']:
        md.append(f"| {c['name']} | {'✅' if c['ok'] else '❌'} | {c['detail'].replace('|', '/')[:160]} |")
    (REPORTS_DIR / 'compat-report.md').write_text('\n'.join(md) + '\n')
    print(f'[compat] {len(report["checks"])} checks passed; report {out}')
    return 0
