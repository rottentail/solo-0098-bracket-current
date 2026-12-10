"""Manage one full 汐签 stack (desk + reed + mist) as loopback subprocesses.

Each role runs ``verify/lab/role_worker.py`` from a chosen source root with its
own SQLite file under ``home``.  This is the local, Docker-free twin of
compose.yaml: same code, same HTTP protocol, separate databases, real replication
over HTTP.
"""
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

from .http_client import LabClient

LAB_DIR = Path(__file__).resolve().parent
WORKER = LAB_DIR / 'role_worker.py'
ROLES = ('desk', 'reed', 'mist')


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


class RoleProcess:
    def __init__(self, role, proc, port, db_path, log_path):
        self.role = role
        self.proc = proc
        self.port = port
        self.db_path = db_path
        self.log_path = log_path
        self.log_handle = None

    def alive(self):
        return self.proc.poll() is None

    def stop(self, timeout=8.0):
        if self.proc.poll() is not None:
            return
        try:
            os.killpg(os.getpgid(self.proc.pid), 15)
        except ProcessLookupError:
            pass
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(self.proc.pid), 9)
            except ProcessLookupError:
                pass
            self.proc.wait(timeout=5)
        if self.log_handle is not None:
            self.log_handle.close()
            self.log_handle = None

    def start(self, root, home, ports, log_dir):
        raise NotImplementedError


class Stack:
    def __init__(self, name, root, home, run_dir=None, bell_host='bell', bell_port=6379):
        self.name = name
        self.root = str(Path(root).resolve())
        self.home = Path(home)
        self.home.mkdir(parents=True, exist_ok=True)
        self.run_dir = Path(run_dir) if run_dir else self.home.parent
        self.log_dir = self.run_dir / 'logs'
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.bell_host = bell_host
        self.bell_port = bell_port
        self.ports = {role: free_port() for role in ROLES}
        self.roles = {}
        self.clients = {role: LabClient(f'http://127.0.0.1:{self.ports[role]}') for role in ROLES}
        self.desk_url = self.clients['desk'].base
        self.reed_url = self.clients['reed'].base
        self.mist_url = self.clients['mist'].base
        self._started = False

    def _spawn(self, role):
        port = self.ports[role]
        db_path = self.home / f'{role}.sqlite'
        log_path = self.log_dir / f'{self.name}-{role}.log'
        log_handle = open(log_path, 'ab', buffering=0)
        cmd = [
            sys.executable, '-I', str(WORKER),
            '--root', self.root,
            '--role', role,
            '--home', str(self.home),
            '--port', str(port),
            '--desk-url', self.desk_url,
            '--reed-url', self.reed_url,
            '--mist-url', self.mist_url,
            '--bell-host', self.bell_host,
            '--bell-port', str(self.bell_port),
        ]
        proc = subprocess.Popen(
            cmd, cwd=str(self.home), stdout=log_handle, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, start_new_session=True,
        )
        rp = RoleProcess(role, proc, port, db_path, log_path)
        rp.log_handle = log_handle
        self.roles[role] = rp
        return rp

    def start(self, wait_ready=True, timeout=25.0):
        if self._started:
            return self
        for role in ROLES:
            self._spawn(role)
        if wait_ready:
            self.wait_healthy(timeout=timeout)
        self._started = True
        return self

    def wait_healthy(self, timeout=25.0):
        deadline = time.monotonic() + timeout
        last_error = None
        while time.monotonic() < deadline:
            ok = True
            for role in ROLES:
                rp = self.roles.get(role)
                if rp is None or not rp.alive():
                    ok = False
                    last_error = f'{role} process exited'
                    break
                result = self.clients[role].health()
                if result.status != 200:
                    ok = False
                    last_error = f'{role} health status={result.status} {result.payload}'
                    break
            if ok:
                return True
            time.sleep(0.1)
        raise RuntimeError(f'stack {self.name} ({self.root}) did not become healthy: {last_error}')

    def stop_role(self, role):
        rp = self.roles.get(role)
        if rp:
            rp.stop()

    def start_role(self, role):
        """Restart a previously stopped role with the same home/port."""
        old = self.roles.get(role)
        if old is not None and old.alive():
            return
        self._spawn(role)
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            rp = self.roles[role]
            if not rp.alive():
                raise RuntimeError(f'{role} restart exited; see {rp.log_path}')
            if self.clients[role].health().status == 200:
                return
            time.sleep(0.1)
        raise RuntimeError(f'{role} restart not healthy')

    def stop(self):
        for role in ROLES:
            rp = self.roles.get(role)
            if rp:
                rp.stop()
        self._started = False

    def __enter__(self):
        return self.start()

    def __exit__(self, exc_type, exc, tb):
        self.stop()
        return False

    def tail_log(self, role, bytes_=4000):
        path = self.log_dir / f'{self.name}-{role}.log'
        try:
            data = path.read_bytes()
            return data[-bytes_:].decode('utf-8', 'replace')
        except OSError:
            return ''
