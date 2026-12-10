import os

BANDS = ('silt', 'shoal', 'shelf')
POOLS = ('reed', 'mist')
PORT = int(os.environ.get('PORT', '8080'))
DB_FILE = os.environ.get('DB_FILE', '/volume/desk.sqlite')
ROLE = os.environ.get('ROLE', 'desk')
POOL = os.environ.get('POOL', '')
DESK_URL = os.environ.get('DESK_URL', 'http://desk:8080')
POOL_URLS = {pool: os.environ.get(f'POOL_URL_{pool.upper()}', f'http://{pool}:8080') for pool in POOLS}
# Redis 仅作即时唤醒；缺省仍是 Compose 网络里的 bell 服务。本地演练可指向桩服务。
BELL_HOST = os.environ.get('BELL_HOST', 'bell')
BELL_PORT = int(os.environ.get('BELL_PORT', '6379'))
LEASE_MIN_MS = 100
LEASE_MAX_MS = 15_000
DEFER_MAX_MS = 30_000
