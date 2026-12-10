"""本机运行区：独立进程与卷，用于真实 HTTP 演练。"""
import os
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def wait(port, seconds=15):
    limit = time.monotonic() + seconds
    while time.monotonic() < limit:
        try:
            urllib.request.urlopen(f'http://127.0.0.1:{port}/health', timeout=.5).read()
            return
        except OSError:
            time.sleep(.05)
    raise SystemExit(f'{port} 未就绪')


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def main():
    area = Path(sys.argv[1])
    area.mkdir(parents=True, exist_ok=True)
    desk, reed, mist = free_port(), free_port(), free_port()
    env = os.environ | {'PYTHONPATH':str(ROOT), 'PYTHONUNBUFFERED':'1'}
    common = env | {'BELL_HOST':'127.0.0.1', 'DESK_URL':f'http://127.0.0.1:{desk}'}
    services = [
        (env | {'ROLE':'desk', 'DB_FILE':str(area/'desk.sqlite'), 'PORT':str(desk), 'BELL_PORT':'9'},
         'desk', f'http://127.0.0.1:{reed}', f'http://127.0.0.1:{mist}'),
        (common | {'ROLE':'pool', 'POOL':'reed', 'DB_FILE':str(area/'reed.sqlite'), 'PORT':str(reed)}, 'reed', None, None),
        (common | {'ROLE':'pool', 'POOL':'mist', 'DB_FILE':str(area/'mist.sqlite'), 'PORT':str(mist)}, 'mist', None, None),
    ]
    configs, processes = [], []
    for config, name, reed_url, mist_url in services:
        config = config | ({'REED_URL':reed_url, 'MIST_URL':mist_url} if reed_url else {})
        configs.append(config)
        processes.append(subprocess.Popen(
            [sys.executable, '-m', 'current.main'], env=config, cwd=ROOT,
            stdout=open(area/f'{name}.log', 'w'), stderr=subprocess.STDOUT))
    try:
        for port in (desk, reed, mist):
            wait(port)
        subprocess.run([sys.executable, '-m', 'drill.run', *sys.argv[2:]], check=True,
                       env=env | {'DESK_URL':f'http://127.0.0.1:{desk}'}, cwd=ROOT)
    finally:
        for process in processes:
            process.terminate()
        for process in processes:
            process.wait(timeout=10)


if __name__ == '__main__':
    main()
