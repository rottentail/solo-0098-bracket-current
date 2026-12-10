import os

BANDS = ('silt', 'shoal', 'shelf')
POOLS = ('reed', 'mist')
PORT = int(os.environ.get('PORT', '8080'))
DB_FILE = os.environ.get('DB_FILE', '/volume/desk.sqlite')
ROLE = os.environ.get('ROLE', 'desk')
POOL = os.environ.get('POOL', '')
DESK_URL = os.environ.get('DESK_URL', 'http://desk:8080')
POOL_URLS = {pool: os.environ.get(f'POOL_URL_{pool.upper()}', f'http://{pool}:8080') for pool in POOLS}
LEASE_MIN_MS = 100
LEASE_MAX_MS = 15_000
DEFER_MAX_MS = 30_000
# 续期：单次请求允许的延长量上限（业务上限由累计倍数规则裁决）。
RENEW_EXTEND_MIN_MS = 1
RENEW_EXTEND_MAX_MS = 24 * 60 * 60 * 1000
# 同一凭据的累计续期延长量不得超过初次领取时长的倍数。
RENEW_CAP_FACTOR = 3
