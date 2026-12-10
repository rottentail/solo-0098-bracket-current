"""Runtime adapters for the rolling entry.

Two backends behind one interface:

``Compose`` drives a real Compose project. ``prepare`` builds an image for a
version, ``start`` recreates a single service with that tag and requires its
health probe to pass, ``stop`` stops the service without touching its volume,
``recover`` brings the last good image back. Versions are read from inside the
running container, never from the tag the orchestrator requested.

``Local`` runs the same application as isolated processes against a scratch
directory. Each pool process can be killed and respawned with a different
version, so the identical orchestration logic can be rehearsed where no
container engine is available. It is a rehearsal backend, not a Compose run.
"""
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

from current.config import POOLS
from current.transport import exchange

ROOT = Path(__file__).resolve().parent.parent


class RuntimeFault(Exception):
    pass


def free_port():
    with socket.socket() as probe:
        probe.bind(('127.0.0.1', 0))
        return probe.getsockname()[1]


def tail(result, limit=500):
    return ((result.stderr or result.stdout or '').strip())[-limit:]


class Compose:
    name = 'compose'

    def __init__(self, project, root=ROOT):
        self.project = project
        self.root = Path(root)
        self.environment = os.environ | {'COMPOSE_PROJECT_NAME': project}
        self.port = int(os.environ.get('CURRENT_PORT', '18898'))

    def origin(self):
        return f'http://127.0.0.1:{self.port}'

    def _compose(self, *arguments, environment=None, timeout=None):
        return subprocess.run(['docker', 'compose', *arguments], cwd=self.root,
                              env=environment or self.environment, capture_output=True,
                              text=True, timeout=timeout)

    def _tagged(self, pool, version):
        return self.environment | {f'{pool.upper()}_VERSION': version}

    def preflight(self):
        if not shutil.which('docker'):
            raise RuntimeFault('找不到 docker 命令；请在有 Compose 的主机上运行')
        if self._compose('version').returncode != 0:
            raise RuntimeFault('docker compose 不可用')
        if self._compose('config', '--quiet').returncode != 0:
            raise RuntimeFault('Compose 项目配置无效')

    def up_initial(self, versions):
        for pool, version in versions.items():
            self.prepare(pool, version)
        result = self._compose('up', '-d', '--wait')
        if result.returncode != 0:
            raise RuntimeFault(f'Compose 启动失败：{tail(result)}')

    def prepare(self, pool, version):
        # The version is a build argument baked into the image, so the layer
        # that installs it must be rebuilt whenever the tag changes. Building
        # without cache keeps an old tag from silently surviving a rebuild.
        result = self._compose('build', '--no-cache', pool,
                               environment=self._tagged(pool, version), timeout=300)
        if result.returncode != 0:
            raise RuntimeFault(f'{pool} 的 {version} 镜像构建失败：{tail(result)}')

    def start(self, pool, version, health_seconds=60):
        result = self._compose('up', '-d', '--no-deps', '--wait', '--wait-timeout',
                               str(health_seconds), '--force-recreate', pool,
                               environment=self._tagged(pool, version), timeout=180)
        if result.returncode != 0:
            return False
        stamp, status = self.stamp(pool)
        return status == 200 and stamp.get('version') == version and stamp.get('health') == 'ok'

    def stop(self, pool):
        result = self._compose('stop', pool, timeout=60)
        if result.returncode != 0:
            raise RuntimeFault(f'停止 {pool} 失败：{tail(result)}')

    def recover(self, pool):
        result = self._compose('start', pool, timeout=90)
        if result.returncode != 0:
            raise RuntimeFault(f'恢复 {pool} 失败：{tail(result)}')

    def stamp(self, pool):
        result = subprocess.run(['docker', 'compose', 'exec', '-T', pool,
                                 'python', '-m', 'current.selfcheck'],
                                cwd=self.root, env=self.environment, capture_output=True,
                                text=True, timeout=10)
        if result.returncode != 0:
            return {'status':'offline', 'pool':pool}, 0
        try:
            return json.loads(result.stdout.strip().splitlines()[-1]), 200
        except (ValueError, IndexError):
            return {'status':'offline', 'pool':pool}, 0

    def image_tag(self, pool):
        """The tag the running container was created from, read from Docker."""
        container = self._compose('ps', '-q', pool, timeout=30).stdout.strip()
        if not container:
            return None
        result = subprocess.run(['docker', 'inspect', '--format', '{{.Config.Image}}', container],
                                capture_output=True, text=True)
        return result.stdout.strip() if result.returncode == 0 else None

    def close(self):
        pass


class Local:
    """Process-per-service backend used when no container engine is present.

    A run leaves the desk and both pools running as detached processes and
    records their ports and pids in ``<root>/stack.json``. The next run adopts
    that stack, so an interrupted replacement resumes against the same live
    processes. ``stop`` then truly removes one pool process, which is what lets
    the entry prove a credential settles while its side is down.
    """

    name = 'local'

    def __init__(self, root, versions, simulator=None):
        self.root = Path(root)
        self.versions = dict(versions)
        self.simulator = simulator
        self.processes = {}
        self.ports = {}
        self.desks = None
        self.stack_file = self.root / 'stack.json'

    def origin(self):
        return f'http://127.0.0.1:{self.desks}'

    def preflight(self):
        if not (ROOT / 'current').is_dir():
            raise RuntimeFault(f'找不到应用代码：{ROOT}')
        if self.stack_file.exists():
            self.adopt()

    def up_initial(self, versions):
        self.versions = dict(versions)
        self.root.mkdir(parents=True, exist_ok=True)
        if self.stack_file.exists():
            self.adopt()
            for pool in POOLS:
                if pool not in self.processes:
                    self._spawn(pool)
            return
        self.desks = free_port()
        self.ports['desk'] = self.desks
        for pool in POOLS:
            self.ports[pool] = free_port()
        self._spawn('desk')
        for pool in POOLS:
            self._spawn(pool)
        self._save()
        self._wait_origin(30)

    def adopt(self):
        stored = json.loads(self.stack_file.read_text())
        self.desks = stored['desk']
        self.ports = stored['ports']
        self.versions.update(stored.get('versions', {}))
        for service, pid in stored.get('pids', {}).items():
            if alive(pid):
                self.processes[service] = Detached(pid)

    def _save(self):
        pids = {service: process.pid for service, process in self.processes.items()
                if isinstance(process, Detached) or process.poll() is None}
        self.stack_file.write_text(json.dumps({'desk':self.desks, 'ports':self.ports,
                                               'versions':self.versions, 'pids':pids}, indent=1))

    def prepare(self, pool, version):
        self.versions[pool] = version
        self._save()

    def start(self, pool, version, health_seconds=60):
        self._stop(pool)
        self.versions[pool] = self.simulator.attempt(pool, version) if self.simulator else version
        self._spawn(pool)
        self._save()
        deadline = time.monotonic() + health_seconds
        while time.monotonic() < deadline:
            if self._exited(pool):
                return False
            stamp, status = self.stamp(pool)
            if status == 200 and stamp.get('health') == 'ok' and stamp.get('version') == version:
                return True
            time.sleep(.05)
        return False

    def stop(self, pool):
        self._stop(pool)
        self._save()

    def recover(self, pool):
        if self._exited(pool):
            self._spawn(pool)
            self._save()

    def _stop(self, pool):
        process = self.processes.pop(pool, None)
        if process is None:
            return
        if isinstance(process, Detached):
            process.terminate_group()
        else:
            terminate_child(process)
        self._save()

    def _spawn(self, service):
        path = self.root / service
        path.mkdir(parents=True, exist_ok=True)
        (path / 'volume').mkdir(exist_ok=True)
        if service not in self.ports:
            self.ports[service] = free_port()
        if service == 'desk':
            self.desks = self.ports['desk']
        environment = os.environ | {
            'ROLE': 'desk' if service == 'desk' else 'pool',
            'POOL': '' if service == 'desk' else service,
            'PORT': str(self.ports[service]),
            'VERSION': self.versions.get(service, 'dev'),
            'DB_FILE': str(path / 'volume' / ('desk.sqlite' if service == 'desk' else 'mirror.sqlite')),
            'DESK_URL': self.origin(),
            'BELL_DISABLED': '1',
            'POOL_URL_REED': f'http://127.0.0.1:{self.ports["reed"]}',
            'POOL_URL_MIST': f'http://127.0.0.1:{self.ports["mist"]}',
        }
        stream = open(self.root / f'{service}.log', 'a')
        child = subprocess.Popen([sys.executable, '-m', 'current.main'], cwd=str(ROOT),
                                 env=environment, stdout=stream, stderr=stream,
                                 start_new_session=True)
        self.processes[service] = child
        (self.root / f'{service}.pid').write_text(str(child.pid))

    def _exited(self, service):
        process = self.processes.get(service)
        if process is None:
            return True
        if isinstance(process, Detached):
            return not alive(process.pid)
        return process.poll() is not None

    def stamp(self, pool):
        if self._exited(pool):
            return {'status':'offline', 'pool':pool}, 0
        try:
            status, stamp = exchange(f'http://127.0.0.1:{self.ports[pool]}', '/version', timeout=1)
            return stamp, status
        except (OSError, ValueError):
            return {'status':'offline', 'pool':pool}, 0

    def image_tag(self, pool):
        return f'bracket-current:{self.versions.get(pool, "dev")}'

    def _wait_origin(self, seconds):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                status, _ = exchange(self.origin(), '/version', timeout=.5)
                if status == 200:
                    return
            except (OSError, ValueError):
                pass
            time.sleep(.05)
        raise RuntimeFault('本地入口未在时限内就绪')

    def close(self):
        """Leave the stack running; use ``down`` to tear it down."""
        pass

    def down(self):
        for service in ('reed', 'mist', 'desk'):
            self._stop(service)
        try:
            self.stack_file.unlink()
        except FileNotFoundError:
            pass
        for service in ('reed', 'mist', 'desk'):
            try:
                (self.root / f'{service}.pid').unlink()
            except FileNotFoundError:
                pass


def terminate_child(child):
    """Stop a Popen we own, signalling its whole group so threads end too."""
    if child.poll() is not None:
        return
    try:
        os.killpg(os.getpgid(child.pid), signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        child.wait(timeout=.6)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(child.pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
        child.wait()


class Detached:
    """A pid adopted from a previous run, with no Popen handle."""

    def __init__(self, pid):
        self.pid = pid

    def terminate_group(self):
        kill_group(self.pid, signal.SIGTERM)
        for _ in range(15):
            if not alive(self.pid):
                return
            time.sleep(.02)
        kill_group(self.pid, signal.SIGKILL)
        for _ in range(10):
            if not alive(self.pid):
                return
            time.sleep(.02)

    def poll(self):
        return None if alive(self.pid) else -1


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def kill_group(pid, number):
    try:
        os.killpg(os.getpgid(pid), number)
    except (ProcessLookupError, PermissionError):
        pass
