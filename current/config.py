import os

BANDS = ('silt', 'shoal', 'shelf')
POOLS = ('reed', 'mist')
KINDS = ('ordinary', 'repair')
# 同类补修连续有效发放的上限：任意连续五次有效发放至少含一项普通整理。
# 同一上限也约束补修排头后的等待：计数满 4 后下一次必须让给普通整理，
# 因此补修成为可领取的同类排头时至多再等四次有效发放。
REPAIR_RUN_LIMIT = 4
PORT = 8080
DB_FILE = os.environ.get('DB_FILE', '/volume/desk.sqlite')
ROLE = os.environ.get('ROLE', 'desk')
POOL = os.environ.get('POOL', '')
DESK_URL = 'http://desk:8080'
POOL_URLS = {pool: f'http://{pool}:8080' for pool in POOLS}
LEASE_MIN_MS = 100
LEASE_MAX_MS = 15_000
DEFER_MAX_MS = 30_000
