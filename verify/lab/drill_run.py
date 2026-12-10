"""Boot a Docker-free refactored stack + fake Bell stub and run drill.fourway."""
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

VERIFY_DIR = Path(__file__).resolve().parents[1]
WORKSPACE = VERIFY_DIR.parent
REPORTS_DIR = VERIFY_DIR / 'reports'
QA_HOME = Path(os.environ.get('BRACKET_QA_HOME', '/tmp/bracket-qa'))

sys.path.insert(0, str(VERIFY_DIR))
sys.path.insert(0, str(WORKSPACE))

from lab.stack import Stack  # noqa: E402


def _start_fake_bell( home):
    state_file = home / 'bell.json'
    log = open(home / 'fake-bell.log', 'ab', buffering=0)
    proc = subprocess.Popen(
        [sys.executable, '-I', str(VERIFY_DIR / 'lab' / 'fake_bell.py'),
         '--port', '0', '--state-file', str(state_file)],
        cwd=str(home), stdout=log, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
        start_new_session=True)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if state_file.exists():
            try:
                info = json.loads(state_file.read_text())
                return proc, log, info['host'], int(info['port'])
            except (ValueError, KeyError):
                pass
        if proc.poll() is not None:
            raise RuntimeError('fake bell exited; see fake-bell.log')
        time.sleep(0.05)
    raise RuntimeError('fake bell did not write state')


def run_drill(writers=4, per_writer=24, p95_limit=250.0):
    run_id = datetime.now().strftime('%Y%m%d-%H%M%S') + '-' + os.urandom(3).hex()
    home = QA_HOME / 'drill' / run_id / 'stack'
    home.mkdir(parents=True, exist_ok=True)
    bell_proc = bell_log = None
    stack = None
    try:
        bell_proc, bell_log, bell_host, bell_port = _start_fake_bell(home)
        stack = Stack('fourway', WORKSPACE, home, run_dir=home,
                      bell_host=bell_host, bell_port=bell_port)
        stack.start(timeout=30)
        # drill.client / drill.crossings bind DESK_URL from current.config at
        # import time; set the environment before importing the drill package.
        os.environ['DESK_URL'] = stack.desk_url
        os.environ['BRACKET_DRILL_RUN'] = run_id
        from drill.fourway import run_four_way
        result = run_four_way(f'qa-{run_id}', writers=writers, per_writer=per_writer,
                              p95_limit=p95_limit)
        result['run_id'] = run_id
        result['desk_url'] = stack.desk_url
        result['bell'] = {'host': bell_host, 'port': bell_port, 'stub': True}
        REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        (REPORTS_DIR / 'fourway-report.json').write_text(
            json.dumps(result, ensure_ascii=False, indent=2, default=str))
        md = [
            '# 四路持续登记演练报告（跨线案例织入）', '',
            f'- run: `{run_id}`',
            f"- 四路写线程 × 每路 {result['first_registrations'] // result['paths']} 条首发；"
            f"首发样本 {result['latency_samples']}；重投 {result['duplicate_replays']}；结果登记 {result['consumed_outcomes']}",
            f"- **首发 P95 = {result['p95_ms']} ms（阈值 {result['p95_limit_ms']} ms，"
            f"{'PASS' if result['p95_pass'] else 'FAIL'}）**；P50={result['p50_ms']}，MAX={result['max_ms']}",
            f"- silt 消费者发放分布：{result['silt_outcome_pools']}；旧锚点线路：{result['silt_old_anchor_pool']}",
            f"- 双边卷核对：{'全部 matched' if all(p['matched'] for p in result['mirrors']['pools']) else '未一致'}",
            '', '## 织入的跨线/生命周期检查点', '',
        ]
        cp = result['checkpoints']
        md.append('### silt 持续流量中的切换 + 旧锚点')
        md.append('```json')
        md.append(json.dumps(cp['silt_cross'], ensure_ascii=False, indent=2, default=str))
        md.append('```')
        md.append('### shoal 跨线全套（正向/竞争/新线/旧线/反向）')
        md.append('```json')
        md.append(json.dumps(cp['shoal_cross_line'], ensure_ascii=False, indent=2, default=str))
        md.append('```')
        md.append('### shelf 截止/重领')
        md.append('```json')
        md.append(json.dumps(cp['shelf_deadline'], ensure_ascii=False, indent=2, default=str))
        md.append('```')
        md.append('### shelf 暂缓到点')
        md.append('```json')
        md.append(json.dumps(cp['shelf_defer'], ensure_ascii=False, indent=2, default=str))
        md.append('```')
        (REPORTS_DIR / 'fourway-report.md').write_text('\n'.join(md) + '\n')
        print(json.dumps({
            'run_id': run_id, 'p95_ms': result['p95_ms'], 'p95_pass': result['p95_pass'],
            'first_registrations': result['first_registrations'],
            'consumed_outcomes': result['consumed_outcomes'],
            'pools': result['silt_outcome_pools'],
            'checkpoints': {k: ('ok' if v else 'empty') for k, v in cp.items()},
            'report': str(REPORTS_DIR / 'fourway-report.md'),
        }, ensure_ascii=False, indent=2))
        return 0 if result['p95_pass'] else 1
    finally:
        if stack is not None:
            stack.stop()
        if bell_proc is not None:
            try:
                os.killpg(os.getpgid(bell_proc.pid), 15)
            except ProcessLookupError:
                pass
        if bell_log is not None:
            bell_log.close()
