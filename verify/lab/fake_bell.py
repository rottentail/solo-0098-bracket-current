#!/usr/bin/env python3
"""Tiny RESP stub standing in for Redis in Docker-free local lab runs.

The service only uses Redis for one-shot wakeups (``EVAL`` marker trim and
blocking ``BLPOP`` with a ~0.2s timeout).  This stub:

* answers ``EVAL`` (and anything not BLPOP) immediately with ``:1\\r\\n``;
* holds ``BLPOP`` connections for ~0.2s before answering, matching the real
  poll cadence so mirror followers keep their periodic journal fetch loop.

It binds 127.0.0.1 on an ephemeral port by default and writes the chosen port
as JSON to ``--state-file`` when given.
"""
import argparse
import json
import socket
import threading
import time
from pathlib import Path


def read_command(conn):
    """Read one RESP command; return its decoded uppercase-ish arg list."""
    data = b''
    conn.settimeout(2.0)
    while b'\r\n' not in data and len(data) < 4096:
        chunk = conn.recv(4096)
        if not chunk:
            return None
        data += chunk
    if not data.startswith(b'*'):
        return []
    try:
        first_line, rest = data.split(b'\r\n', 1)
        count = int(first_line[1:])
        args = []
        buf = rest
        for _ in range(count):
            while b'\r\n' not in buf:
                chunk = conn.recv(4096)
                if not chunk:
                    return args
                buf += chunk
            len_line, buf = buf.split(b'\r\n', 1)
            length = int(len_line[1:])
            while len(buf) < length + 2:
                chunk = conn.recv(4096)
                if not chunk:
                    return args
                buf += chunk
            bulk = buf[:length]
            buf = buf[length + 2:]
            args.append(bulk.decode('utf-8', 'replace'))
        return args
    except (ValueError, IndexError):
        return []


def handle(conn, addr):
    try:
        args = read_command(conn)
        if args is None:
            return
        if args and args[0].upper() == 'BLPOP':
            time.sleep(0.2)
            conn.sendall(b':1\r\n')
        else:
            conn.sendall(b':1\r\n')
    except OSError:
        pass
    finally:
        try:
            conn.close()
        except OSError:
            pass


def serve(host, port, state_file):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(64)
    actual = srv.getsockname()[1]
    if state_file:
        Path(state_file).write_text(json.dumps({'host': host, 'port': actual}))
    print(json.dumps({'bell_host': host, 'bell_port': actual}), flush=True)
    while True:
        conn, addr = srv.accept()
        threading.Thread(target=handle, args=(conn, addr), daemon=True).start()


def main():
    p = argparse.ArgumentParser()
    p.add_argument('--host', default='127.0.0.1')
    p.add_argument('--port', type=int, default=0)
    p.add_argument('--state-file', default='')
    args = p.parse_args()
    serve(args.host, args.port, args.state_file or None)


if __name__ == '__main__':
    main()
