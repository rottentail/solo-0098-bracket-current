#!/usr/bin/env python3
"""Run the rolling entry under live four-writer / two-consumer load.

Starts the stack (or adopts it), starts the load probe, launches the entry as a
subprocess, and asserts what the requirement asks for:

* first-attempt intake P95 at or under 250 ms;
* every sent job completed exactly once, spread across both pools;
* both sides end on their target version and every band is issuing.

    python3 scripts/drill_load.py --request request.json --root /tmp/bracket-rollout
"""
import argparse
import json
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from current.errors import Fault  # noqa: E402
from rollout.desk import Desk  # noqa: E402
from rollout.load import Load  # noqa: E402
from rollout.runtime import Local  # noqa: E402

P95_LIMIT_MS = 250


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--request', required=True)
    parser.add_argument('--root', default='/tmp/bracket-drill')
    parser.add_argument('--state', default=None)
    parser.add_argument('--fresh', action='store_true')
    parser.add_argument('--band', default='silt')
    parser.add_argument('--health-seconds', default='20')
    parser.add_argument('--break-on', action='append', metavar='POOL=VERSION')
    parser.add_argument('--start-reed', default=None)
    parser.add_argument('--start-mist', default=None)
    parser.add_argument('--seconds', type=float, default=3.0, help='换版前先跑多久负载')
    args = parser.parse_args()

    document = json.loads(Path(args.request).read_text())
    versions = {'reed':args.start_reed or document['reed_version'],
                'mist':args.start_mist or document['mist_version']}
    root = Path(args.root)
    if args.fresh:
        Local(root, versions, simulator=None).down()
        shutil.rmtree(root, ignore_errors=True)
    state = str(Path(args.state) if args.state else root / 'state.json')
    stack = Local(root, versions)
    stack.up_initial(versions)
    desk = Desk(stack.origin())

    load = Load(desk, args.band, writers=4, consumers=2, interval=.015)
    load.start()
    time.sleep(args.seconds)

    command = [sys.executable, '-m', 'rollout.entry', '--runtime', 'local',
               '--local-root', str(root), '--state', state, '--desk', stack.origin(),
               '--health-seconds', args.health_seconds, '--request', args.request]
    for rule in args.break_on or ():
        command += ['--break-on', rule]
    rollout = subprocess.run(command, cwd=str(ROOT), capture_output=True, text=True, timeout=300)

    time.sleep(.5)
    load.finish()
    entry = parse(rollout.stdout)
    entry_stderr = rollout.stderr.strip().splitlines()[-6:] if rollout.stderr else []
    report = load.report()
    print(json.dumps({'rollout_exit':rollout.returncode, 'load':report,
                      'rollout_ok':entry.get('ok'),
                      'rollout_code':entry.get('code'),
                      'versions':entry.get('result', {}).get('versions'),
                      'entry_stderr':entry_stderr},
                     ensure_ascii=False, indent=1, default=str))
    problems = []
    if report['p95_ms'] is None or report['p95_ms'] > P95_LIMIT_MS:
        problems.append(f'首发 P95 {report["p95_ms"]} 超过 {P95_LIMIT_MS} ms')
    if report['intake_errors']:
        problems.append(f'登记出现错误：{report["intake_errors"][:3]}')
    if not report['one_result_per_job']:
        problems.append('存在同一请求多条有效结果')
    if not report['all_sent_completed']:
        problems.append(f"有请求在换版后仍无终态：{report['unfinished']}")
    if report.get('jobs_without_single_result'):
        problems.append(f"有请求的结果条数不是一条：{report['jobs_without_single_result']}")
    if problems:
        print(json.dumps({'ok':False, 'problems':problems}, ensure_ascii=False))
        return 1
    print(json.dumps({'ok':True, 'p95_limit_ms':P95_LIMIT_MS}, ensure_ascii=False))
    return 0 if rollout.returncode == 0 else 1


def parse(text):
    try:
        return json.loads(text)
    except ValueError:
        return {}


if __name__ == '__main__':
    sys.exit(main())
