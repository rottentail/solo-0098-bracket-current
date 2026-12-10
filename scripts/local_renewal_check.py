#!/usr/bin/env python3
"""在本机以三个真实 Python 服务（入口 + 苇口 + 岚口）运行演练，无需 Docker。

用法：
    python3 scripts/local_renewal_check.py [renewal|lifecycle|crossing|concurrent|all]

它会：
1. 在临时目录为三个服务各建一个 SQLite 卷；
2. 用 scripts/local_service.py 启动 desk(18080)/reed(18081)/mist(18082)；
3. 等待 /health；
4. 以 DESK_URL 指向本地入口运行 drill.run（与 Compose load 容器同一入口）；
5. 退出时清理子进程，并保留运行目录与日志路径供排查。
"""
import os
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = sys.argv[1] if len(sys.argv) > 1 else 'renewal'
RUNTIME = Path(tempfile.mkdtemp(prefix='bracket-local-check-'))
LOGS = RUNTIME / 'logs'
LOGS.mkdir(parents=True, exist_ok=True)

PORTS = {'desk': 18080, 'reed': 18081, 'mist': 18082}


def wait_health(port, timeout=25):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f'http://127.0.0.1:{port}/health', timeout=1) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError(f'端口 {port} 的服务在 {timeout}s 内未就绪，见 {LOGS}')


def spawn(role):
    env = os.environ.copy()
    env.update({
        'PYTHONPATH': str(ROOT),
        'PYTHONUNBUFFERED': '1',
        'ROLE': 'desk' if role == 'desk' else 'pool',
        'PORT': str(PORTS[role]),
        'DB_FILE': str(RUNTIME / f'{role}.sqlite'),
    })
    if role == 'desk':
        env.update({'POOL_URL_REED': f'http://127.0.0.1:{PORTS["reed"]}',
                    'POOL_URL_MIST': f'http://127.0.0.1:{PORTS["mist"]}'})
    else:
        env.update({'POOL': role, 'DESK_URL': f'http://127.0.0.1:{PORTS["desk"]}'})
    log_handle = open(LOGS / f'{role}.log', 'wb')
    process = subprocess.Popen(
        [sys.executable, str(ROOT / 'scripts' / 'local_service.py')],
        cwd=str(ROOT), env=env, stdout=log_handle, stderr=subprocess.STDOUT)
    return process, log_handle


def main():
    handles = [spawn(role) for role in ('desk', 'reed', 'mist')]
    try:
        for role, port in PORTS.items():
            wait_health(port)
        print(f'[local-check] 三个服务已就绪，运行目录 {RUNTIME}', flush=True)
        env = os.environ.copy()
        env['DESK_URL'] = f'http://127.0.0.1:{PORTS["desk"]}'
        completed = subprocess.run(
            [sys.executable, '-m', 'drill.run', '--workflow', WORKFLOW],
            cwd=str(ROOT), env=env)
        print(f'[local-check] drill {WORKFLOW} 退出码 {completed.returncode}', flush=True)
        return completed.returncode
    finally:
        for process, log_handle in handles:
            process.terminate()
        for process, log_handle in handles:
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
            log_handle.close()
        print(f'[local-check] 日志与数据库保留在 {RUNTIME}', flush=True)


if __name__ == '__main__':
    sys.exit(main())
