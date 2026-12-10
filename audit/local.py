"""Start the real three services locally when Docker is unavailable.

The acceptance is required to run independently. That means it may not depend
on the production ``reconcile`` verdict, and it should not depend on Docker
either: this launcher starts one desk and two pool processes with their own
SQLite files on loopback ports, exactly as Compose would, and stops them cleanly.

    python -m audit.local --root /tmp/bracket-audit --start
    python -m audit.run --desk http://127.0.0.1:18098 ...

The desk is the production entry point unchanged. ``PORT``, ``DESK_URL``,
``POOL_URL_*`` and ``BELL_*`` are the only switches needed; with none of them
set Compose still resolves the original host names.
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import urlopen

PORTS = {'desk': 18098, 'reed': 18099, 'mist': 18100}
SERVICE_ROOT = Path(__file__).resolve().parent.parent


def launch(root):
    root = Path(root)
    procs = {}
    root.mkdir(parents=True, exist_ok=True)
    env = {
        'DESK_URL': f'http://127.0.0.1:{PORTS["desk"]}',
        'POOL_URL_REED': f'http://127.0.0.1:{PORTS["reed"]}',
        'POOL_URL_MIST': f'http://127.0.0.1:{PORTS["mist"]}',
        'BELL_HOST': '127.0.0.1',
        'BELL_PORT': '1',          # nothing listens; wakeups simply fail fast
        'PYTHONPATH': str(SERVICE_ROOT),
    }
    roles = [('desk', {'ROLE': 'desk', 'DB_FILE': str(root / 'desk.sqlite')}),
             ('reed', {'ROLE': 'pool', 'POOL': 'reed', 'DB_FILE': str(root / 'reed.sqlite')}),
             ('mist', {'ROLE': 'pool', 'POOL': 'mist', 'DB_FILE': str(root / 'mist.sqlite')})]
    for name, extra in roles:
        full = dict(os.environ, **env, PORT=str(PORTS[name]), **extra)
        log = open(root / f'{name}.log', 'ab')
        procs[name] = subprocess.Popen([sys.executable, '-m', 'current.main'],
                                       cwd=str(SERVICE_ROOT), env=full,
                                       stdout=log, stderr=log)
    for name in procs:
        wait_health(name)
    return procs


def wait_health(name, seconds=15):
    path = '/health' if name == 'desk' else '/witness'
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        try:
            with urlopen(f'http://127.0.0.1:{PORTS[name]}{path}', timeout=.4) as reply:
                if reply.status == 200:
                    return
        except OSError:
            time.sleep(.05)
    raise RuntimeError(f'{name} 未在 {seconds} 秒内就绪，请查看其日志')


def stop(procs):
    for proc in procs.values():
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)
    for proc in procs.values():
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


def main():
    parser = argparse.ArgumentParser(description='本地启动汐签三服务')
    parser.add_argument('--root', default='/tmp/bracket-current-audit')
    parser.add_argument('--start', action='store_true')
    parser.add_argument('--stop', action='store_true')
    parser.add_argument('--pidfile', default=None)
    parser.add_argument('--json', action='store_true', help='输出供脚本读取的地址')
    args = parser.parse_args()
    if args.json:
        print(json.dumps({name: f'http://127.0.0.1:{port}' for name, port in PORTS.items()}))
    if args.stop:
        pidfile = Path(args.pidfile or Path(args.root) / 'pids')
        for line in pidfile.read_text().split():
            try:
                os.kill(int(line), signal.SIGTERM)
            except ProcessLookupError:
                pass
        pidfile.unlink(missing_ok=True)
        print('已停止')
        return
    procs = launch(args.root)
    pidfile = Path(args.pidfile or Path(args.root) / 'pids')
    pidfile.write_text(' '.join(str(proc.pid) for proc in procs.values()))
    print(f'已启动: desk=18098 reed=18099 mist=18100, 数据在 {args.root}')


if __name__ == '__main__':
    main()
