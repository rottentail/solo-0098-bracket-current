#!/usr/bin/env python3
"""Rehearse the rolling entry without a container engine.

Starts a desk and two pool processes (or adopts an already running stack),
then runs ``rollout.entry`` against them as a subprocess exactly as it would
run against Compose. The stack keeps running so a second invocation resumes
from the real state, and ``--down`` tears it down.

    python3 scripts/rehearse.py --request request.json --root /tmp/bracket-rollout
"""
import argparse
import json
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from rollout.runtime import Local  # noqa: E402


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--request', required=True)
    parser.add_argument('--root', default='/tmp/bracket-rollout')
    parser.add_argument('--state', default=None)
    parser.add_argument('--fresh', action='store_true', help='清空演练目录后重新开始')
    parser.add_argument('--down', action='store_true', help='停止本地栈')
    parser.add_argument('--health-seconds', default='20')
    parser.add_argument('--break-on', action='append', metavar='POOL=VERSION')
    parser.add_argument('--start-reed', default=None, help='reed 初始版本')
    parser.add_argument('--start-mist', default=None, help='mist 初始版本')
    parser.add_argument('--drill', action='append', metavar='WORKFLOW',
                        help='启动后在同一栈上先跑既有 drill 工作流')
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
    try:
        if args.down:
            stack.down()
            print(json.dumps({'stack':'down'}, ensure_ascii=False))
            return 0
        stack.up_initial(versions)
        print(json.dumps({'stack':'up', 'desk':stack.origin(),
                          'versions':{pool:stack.stamp(pool)[0].get('version') for pool in versions}},
                         ensure_ascii=False), file=sys.stderr)
        if args.drill:
            import os
            env = os.environ | {'DESK_URL': stack.origin()}
            for workflow in args.drill:
                print(json.dumps({'drill':workflow}, ensure_ascii=False), file=sys.stderr)
                code = subprocess.run([sys.executable, '-m', 'drill.run', '--workflow', workflow],
                                      cwd=str(ROOT), env=env).returncode
                if code != 0:
                    return code
        command = [sys.executable, '-m', 'rollout.entry', '--runtime', 'local',
                   '--local-root', str(root), '--state', state,
                   '--desk', stack.origin(), '--health-seconds', args.health_seconds,
                   '--request', args.request]
        for rule in args.break_on or ():
            command += ['--break-on', rule]
        return subprocess.run(command, cwd=str(ROOT)).returncode
    finally:
        stack.close()


if __name__ == '__main__':
    sys.exit(main())
