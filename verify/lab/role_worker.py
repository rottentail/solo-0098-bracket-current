#!/usr/bin/env python3
"""Lab role worker: run one 汐签 service role from a source root.

The comparison harness needs to run *both* the pristine baseline snapshot and the
refactored tree as real HTTP services on loopback with private SQLite files,
without Docker.  This worker inserts ``--root`` on sys.path and patches the
``current.config`` constants *before* the role modules import them by value
(``from .config import PORT`` etc.), so an unmodified baseline checkout can also
be launched on arbitrary ports.

Usage (normally spawned by verify/lab/stack.py, not by hand):
    python -I role_worker.py --root /path/to/tree --role desk \
        --home /path/to/home --port 19001 --desk-url http://127.0.0.1:19001 \
        --reed-url http://127.0.0.1:19002 --mist-url http://127.0.0.1:19003
"""
import argparse
import os
import sys


def parse_args():
    p = argparse.ArgumentParser()
    p.add_argument('--root', required=True, help='source tree containing the current/ package')
    p.add_argument('--role', required=True, choices=('desk', 'reed', 'mist'))
    p.add_argument('--home', required=True, help='private directory for this role SQLite file')
    p.add_argument('--port', type=int, required=True)
    p.add_argument('--desk-url', required=True)
    p.add_argument('--reed-url', required=True)
    p.add_argument('--mist-url', required=True)
    p.add_argument('--bell-host', default='bell')
    p.add_argument('--bell-port', type=int, default=6379)
    return p.parse_args()


def main():
    args = parse_args()
    os.makedirs(args.home, exist_ok=True)
    db_file = os.path.join(args.home, f'{args.role}.sqlite')

    # Role selection is read from the environment by current.config / main.
    os.environ['ROLE'] = 'desk' if args.role == 'desk' else 'pool'
    os.environ['POOL'] = '' if args.role == 'desk' else args.role
    os.environ['DB_FILE'] = db_file
    os.environ['PORT'] = str(args.port)
    os.environ['DESK_URL'] = args.desk_url
    os.environ['POOL_URL_REED'] = args.reed_url
    os.environ['POOL_URL_MIST'] = args.mist_url
    os.environ['BELL_HOST'] = args.bell_host
    os.environ['BELL_PORT'] = str(args.bell_port)

    # Ensure the requested tree wins over any current/ on the default path.
    sys.path.insert(0, os.path.abspath(args.root))

    import current.config as config  # noqa: E402  (loaded from --root)

    # Patch before http_service/database/pool_client/replication bind the names.
    config.PORT = args.port
    config.DB_FILE = db_file
    config.DESK_URL = args.desk_url
    config.POOL_URLS = {'reed': args.reed_url, 'mist': args.mist_url}
    if hasattr(config, 'BELL_HOST'):
        config.BELL_HOST = args.bell_host
    if hasattr(config, 'BELL_PORT'):
        config.BELL_PORT = args.bell_port

    import current.main as service  # noqa: E402
    service.main()


if __name__ == '__main__':
    main()
