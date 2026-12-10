#!/usr/bin/env python3
"""Start one lab stack and keep it alive until terminated.

Writes a small JSON state file with the loopback URLs so external drivers
(e.g. ``python -m drill.run --workflow lifecycle`` with DESK_URL) can attach.

Example:
    python3 verify/lab/standalone_stack.py --name dev --root /workspace \
        --home /tmp/bracket-dev --state-file /tmp/bracket-dev/state.json
"""
import argparse
import json
import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lab.stack import Stack  # noqa: E402


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--name', default='standalone')
    p.add_argument('--root', default='/workspace')
    p.add_argument('--home', required=True)
    p.add_argument('--state-file', required=True)
    p.add_argument('--bell-host', default='bell')
    p.add_argument('--bell-port', type=int, default=6379)
    args = p.parse_args()

    home = Path(args.home)
    home.mkdir(parents=True, exist_ok=True)
    stack = Stack(args.name, args.root, home, run_dir=home,
                  bell_host=args.bell_host, bell_port=args.bell_port)
    stack.start()
    state = {
        'desk_url': stack.desk_url,
        'reed_url': stack.reed_url,
        'mist_url': stack.mist_url,
        'ports': stack.ports,
        'home': str(home),
    }
    Path(args.state_file).write_text(json.dumps(state, indent=1))
    print(json.dumps(state), flush=True)

    stopping = False

    def stop(signum, frame):
        nonlocal stopping
        if stopping:
            return
        stopping = True
        print('stopping stack...', flush=True)
        stack.stop()
        sys.exit(0)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    while True:
        time.sleep(3600)


if __name__ == '__main__':
    main()
