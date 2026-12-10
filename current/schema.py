from .config import BANDS
from .database import bootstrap, transaction

SCHEMA = '''
CREATE TABLE IF NOT EXISTS routes (
    band TEXT PRIMARY KEY, pool TEXT NOT NULL, epoch INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS journal (
    seq INTEGER PRIMARY KEY, body TEXT NOT NULL, digest TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS jobs (
    seq INTEGER PRIMARY KEY REFERENCES journal(seq) DEFERRABLE INITIALLY DEFERRED,
    sender TEXT NOT NULL, key TEXT NOT NULL, band TEXT NOT NULL REFERENCES routes(band),
    item TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('ready','leased','done','failed')),
    ready_at INTEGER NOT NULL, attempt INTEGER NOT NULL DEFAULT 0,
    UNIQUE(sender,key)
);
CREATE INDEX IF NOT EXISTS jobs_band ON jobs(band,state,seq);
CREATE TABLE IF NOT EXISTS leases (
    token TEXT PRIMARY KEY, job INTEGER NOT NULL REFERENCES jobs(seq),
    pool TEXT NOT NULL, epoch INTEGER NOT NULL, attempt INTEGER NOT NULL,
    issued INTEGER NOT NULL, deadline INTEGER NOT NULL,
    initial_ms INTEGER NOT NULL DEFAULT 0,
    UNIQUE(job,attempt)
);
CREATE TABLE IF NOT EXISTS decisions (
    token TEXT PRIMARY KEY REFERENCES leases(token), outcome TEXT NOT NULL,
    delay INTEGER NOT NULL, committed INTEGER NOT NULL, event INTEGER REFERENCES journal(seq)
);
CREATE TABLE IF NOT EXISTS renewals (
    token TEXT NOT NULL REFERENCES leases(token),
    op_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    extend_ms INTEGER NOT NULL,
    digest TEXT NOT NULL,
    before_deadline INTEGER NOT NULL,
    after_deadline INTEGER NOT NULL,
    committed INTEGER NOT NULL,
    PRIMARY KEY (token, op_id),
    UNIQUE(token, seq)
);
CREATE INDEX IF NOT EXISTS renewals_token ON renewals(token, seq);
CREATE TABLE IF NOT EXISTS transfers (
    id TEXT PRIMARY KEY, band TEXT NOT NULL REFERENCES routes(band),
    origin TEXT NOT NULL, target TEXT NOT NULL, epoch INTEGER NOT NULL,
    fence INTEGER NOT NULL, digest TEXT NOT NULL, opened INTEGER NOT NULL,
    activated INTEGER, volume TEXT
);
CREATE INDEX IF NOT EXISTS transfers_opened ON transfers(opened DESC);
'''

# 旧版本库升级：leases 增加初次领取时长列，并按签发到原截止回填。
def _migrate(db):
    columns = {row['name'] for row in db.execute('PRAGMA table_info(leases)')}
    if 'initial_ms' not in columns:
        db.execute('ALTER TABLE leases ADD COLUMN initial_ms INTEGER NOT NULL DEFAULT 0')
    db.execute('UPDATE leases SET initial_ms = deadline - issued WHERE initial_ms = 0')


def initialize():
    bootstrap(SCHEMA)
    with transaction(write=True) as db:
        _migrate(db)
        db.executemany('INSERT OR IGNORE INTO routes VALUES (?,\'reed\',1)', [(band,) for band in BANDS])
