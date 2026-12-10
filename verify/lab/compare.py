"""Run the ≥24-group before/after comparison against real loopback stacks.

For every catalog group:
  1. start a pristine baseline stack (git archive of 4925b1a) and the refactored
     tree stack, each with private SQLite homes and loopback ports;
  2. execute the SAME scenario function against both via HTTP;
  3. compare recorded HTTP traces (status/code/canonical observables) and the
     direct-SQLite causal signatures / invariants;
  4. collect per-side scenario checks; tear everything down.

Outputs JSON + Markdown reports under verify/reports and per-run homes under
$BRACKET_QA_HOME (default /tmp/bracket-qa).
"""
import json
import os
import shutil
import subprocess
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

VERIFY_DIR = Path(__file__).resolve().parents[1]
WORKSPACE = VERIFY_DIR.parent
REPORTS_DIR = VERIFY_DIR / 'reports'
BASELINE_REV = '4925b1a'
BASELINE_ROOT = VERIFY_DIR / 'snapshots-baseline'
QA_HOME = Path(os.environ.get('BRACKET_QA_HOME', '/tmp/bracket-qa'))

sys.path.insert(0, str(WORKSPACE))
sys.path.insert(0, str(VERIFY_DIR))

from lab.stack import Stack  # noqa: E402
from lab.http_client import LabClient  # noqa: E402
from lab.context import Ctx  # noqa: E402
from lab.causal import collect_graph, compare_graphs  # noqa: E402
from lab.trace import diff_traces, compare_summaries  # noqa: E402
from cases.catalog import GROUPS  # noqa: E402


def ensure_baseline_snapshot():
    marker = BASELINE_ROOT / '.baseline-rev'
    if (BASELINE_ROOT / 'current' / 'main.py').exists() and marker.exists() \
            and marker.read_text().strip() == BASELINE_REV:
        return BASELINE_ROOT
    if BASELINE_ROOT.exists():
        shutil.rmtree(BASELINE_ROOT)
    BASELINE_ROOT.mkdir(parents=True)
    proc = subprocess.run(['git', 'archive', BASELINE_REV], cwd=str(WORKSPACE),
                          stdout=subprocess.PIPE, check=True)
    import tarfile
    import io
    with tarfile.open(fileobj=io.BytesIO(proc.stdout), mode='r:') as tar:
        tar.extractall(BASELINE_ROOT)
    marker.write_text(BASELINE_REV)
    return BASELINE_ROOT


def _run_side(group, side, root, home, run_dir):
    """Start one stack, run the scenario, collect evidence; always stop."""
    stack = Stack(f'{group.id}-{side}', root, home, run_dir=run_dir)
    ctx = Ctx(group.id, side, None, stack)
    ctx.client = stack.clients['desk']
    evidence = {'side': side, 'checks': [], 'trace_problems': [], 'graph_problems': [],
                'causal_problems': [], 'exception': None, 'summary': None, 'graph': None,
                'logs_tail': {}}
    try:
        stack.start(timeout=30)
        group.fn(ctx)
        # 给复制线程一点追赶时间并做双边核对（场景自身也会等待）。
        try:
            ctx.wait_mirrors(timeout=15)
        except Exception as error:  # noqa: BLE001
            evidence['graph_problems'].append(f'mirror convergence wait failed: {error!r}')
        evidence['checks'] = ctx.rec.checks
        evidence['summary'] = ctx.rec.summary
        evidence['steps'] = ctx.rec.steps
        evidence['graph'] = collect_graph(home)
    except Exception as error:  # noqa: BLE001
        evidence['exception'] = f'{type(error).__name__}: {error}'
        evidence['traceback'] = traceback.format_exc()[-4000:]
        try:
            evidence['logs_tail'] = {r: stack.tail_log(r) for r in ('desk', 'reed', 'mist')}
        except Exception:  # noqa: BLE001
            pass
    finally:
        try:
            evidence['graph'] = evidence.get('graph') or collect_graph(home) if (home / 'desk.sqlite').exists() else None
        except Exception:  # noqa: BLE001
            pass
        stack.stop()
    return evidence


def run_group(group, run_id):
    group_dir = QA_HOME / 'runs' / run_id / group.id
    base_home = group_dir / 'baseline' / 'home'
    ref_home = group_dir / 'refactor' / 'home'
    base_dir = group_dir / 'baseline'
    ref_dir = group_dir / 'refactor'
    for d in (base_home, ref_home):
        d.mkdir(parents=True, exist_ok=True)

    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=2) as pool:
        f_base = pool.submit(_run_side, group, 'baseline', BASELINE_ROOT, base_home, base_dir)
        f_ref = pool.submit(_run_side, group, 'refactor', WORKSPACE, ref_home, ref_dir)
        base = f_base.result()
        ref = f_ref.result()
    elapsed = round(time.monotonic() - started, 1)

    problems = []
    # 1) 场景断言在两侧都必须全过（基线是行为 oracle）。
    for ev in (base, ref):
        if ev['exception']:
            problems.append(f"[{ev['side']}] scenario raised: {ev['exception']}")
        failed = [c for c in ev['checks'] if not c['ok']]
        for c in failed:
            problems.append(f"[{ev['side']}] check failed: {c['name']} :: {c['detail'][:300]}")
        if ev.get('graph') and ev['graph'].get('problems'):
            problems.extend(f"[{ev['side']}] causal invariant: {p}" for p in ev['graph']['problems'][:8])

    # 2) HTTP 轨迹逐步对照（竞争组的突发调用走静默通道，确定性步骤仍比对）。
    class _Rec:
        def __init__(self, ev):
            self.steps = ev.get('steps', [])
            self.summary = ev.get('summary') or {}
    trace_problems = diff_traces(_Rec(base), _Rec(ref))
    problems.extend(trace_problems)

    # 3) 并发汇总计数（G24/G25 等确定性竞争）。
    if group.mode == 'invariants':
        problems.extend(compare_summaries(_Rec(base), _Rec(ref)))

    # 4) 因果图严格一致（safety 组允许竞争分支不同，只保留各自不变量检查）。
    if group.mode != 'safety' and base.get('graph') and ref.get('graph'):
        problems.extend(compare_graphs(base['graph'], ref['graph']))

    passed = not problems
    return {
        'id': group.id,
        'title': group.title,
        'coverage': group.coverage,
        'mode': group.mode,
        'passed': passed,
        'elapsed_s': elapsed,
        'problems': problems[:40],
        'baseline': {
            'exception': base['exception'],
            'checks_total': len(base['checks']),
            'checks_failed': sum(1 for c in base['checks'] if not c['ok']),
            'steps': len(base.get('steps', [])),
            'summary': base.get('summary'),
        },
        'refactor': {
            'exception': ref['exception'],
            'checks_total': len(ref['checks']),
            'checks_failed': sum(1 for c in ref['checks'] if not c['ok']),
            'steps': len(ref.get('steps', [])),
            'summary': ref.get('summary'),
        },
        'homes': {'baseline': str(base_home), 'refactor': str(ref_home)},
    }


def write_reports(results, run_id, started_at):
    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    report = {
        'run_id': run_id,
        'started_at': started_at,
        'finished_at': datetime.now(timezone.utc).isoformat(),
        'baseline_rev': BASELINE_REV,
        'thresholds': {'groups_required': 24},
        'total': len(results),
        'passed': sum(1 for r in results if r['passed']),
        'failed': sum(1 for r in results if not r['passed']),
        'groups': results,
    }
    (REPORTS_DIR / 'comparison-report.json').write_text(
        json.dumps(report, ensure_ascii=False, indent=2))
    latest = REPORTS_DIR / 'comparison-latest.json'
    latest.write_text(json.dumps(report, ensure_ascii=False, indent=2))

    lines = [
        '# 重构前后生命周期对照报告',
        '',
        f"- 运行编号：`{run_id}`",
        f"- 基线版本：`{BASELINE_REV}`（pristine `verify/snapshots-baseline`）",
        f"- 重构树：`/workspace/current`（统一裁决 `current/lifecycle.py`）",
        f"- 组数：{report['total']}（要求 ≥24）；通过 **{report['passed']}** / 失败 {report['failed']}",
        f"- 口径：每组在两套真实 loopback 三服务栈上执行同一脚本，比对 HTTP 状态/错误码、"
        f"可领取性、事件因果图与直接 SQLite 不变量。",
        '',
        '| 组 | 场景 | 覆盖口径 | 模式 | 结果 | 断言(基/重) | 耗时s |',
        '| --- | --- | --- | --- | --- | --- | --- |',
    ]
    for r in results:
        mark = '✅ PASS' if r['passed'] else '❌ FAIL'
        checks = f"{r['baseline']['checks_total'] - r['baseline']['checks_failed']}/{r['baseline']['checks_total']} / " \
                 f"{r['refactor']['checks_total'] - r['refactor']['checks_failed']}/{r['refactor']['checks_total']}"
        lines.append(f"| {r['id']} | {r['title']} | {r['coverage']} | {r['mode']} | {mark} | {checks} | {r['elapsed_s']} |")
    failed = [r for r in results if not r['passed']]
    if failed:
        lines += ['', '## 失败明细', '']
        for r in failed:
            lines.append(f"### {r['id']} {r['title']}")
            for p in r['problems'][:12]:
                lines.append(f'- {p}')
            lines.append('')
    md = '\n'.join(lines) + '\n'
    (REPORTS_DIR / 'comparison-report.md').write_text(md)
    return report


def run_all(only=None):
    ensure_baseline_snapshot()
    QA_HOME.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now().strftime('%Y%m%d-%H%M%S') + '-' + os.urandom(3).hex()
    started_at = datetime.now(timezone.utc).isoformat()
    selected = [g for g in GROUPS if not only or g.id in set(only)]
    print(f'[compare] baseline={BASELINE_ROOT} groups={len(selected)} run={run_id} home={QA_HOME}')
    results = []
    for i, group in enumerate(selected, 1):
        print(f'[compare] ({i}/{len(selected)}) {group.id} {group.title} ...', flush=True)
        try:
            result = run_group(group, run_id)
        except Exception as error:  # noqa: BLE001
            result = {'id': group.id, 'title': group.title, 'coverage': group.coverage,
                      'mode': group.mode, 'passed': False, 'elapsed_s': 0,
                      'problems': [f'runner crashed: {type(error).__name__}: {error}',
                                   traceback.format_exc()[-2000:]],
                      'baseline': {'checks_total': 0, 'checks_failed': 0, 'steps': 0, 'summary': None,
                                   'exception': None},
                      'refactor': {'checks_total': 0, 'checks_failed': 0, 'steps': 0, 'summary': None,
                                   'exception': None},
                      'homes': {}}
        results.append(result)
        print(f"[compare]   -> {'PASS' if result['passed'] else 'FAIL'} "
              f"({result['refactor']['checks_total']} refactor checks, {result['elapsed_s']}s)", flush=True)
        if not result['passed']:
            for p in result['problems'][:6]:
                print('    ! ' + p.replace('\n', ' ')[:500], flush=True)
    report = write_reports(results, run_id, started_at)
    print(f"[compare] report: {REPORTS_DIR / 'comparison-report.md'}")
    print(f"[compare] TOTAL {report['passed']}/{report['total']} passed")
    return 0 if report['failed'] == 0 else 1
