import os

BANDS = ('silt', 'shoal', 'shelf')
POOLS = ('reed', 'mist')
PORT = 8080
DB_FILE = os.environ.get('DB_FILE', '/volume/desk.sqlite')
ROLE = os.environ.get('ROLE', 'desk')
POOL = os.environ.get('POOL', '')
DESK_URL = 'http://desk:8080'
POOL_URLS = {pool: f'http://{pool}:8080' for pool in POOLS}
LEASE_MIN_MS = 100
LEASE_MAX_MS = 15_000
DEFER_MAX_MS = 30_000
WAIT_MAX_MS = 2_000
