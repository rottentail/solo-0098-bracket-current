from contextlib import closing

from .config import BANDS
from .database import bootstrap, connect, transaction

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
    kind TEXT NOT NULL DEFAULT 'ordinary' CHECK(kind IN ('ordinary','repair')),
    UNIQUE(sender,key)
);
CREATE INDEX IF NOT EXISTS jobs_band ON jobs(band,state,seq);
CREATE TABLE IF NOT EXISTS leases (
    token TEXT PRIMARY KEY, job INTEGER NOT NULL REFERENCES jobs(seq),
    pool TEXT NOT NULL, epoch INTEGER NOT NULL, attempt INTEGER NOT NULL,
    issued INTEGER NOT NULL, deadline INTEGER NOT NULL,
    UNIQUE(job,attempt)
);
CREATE TABLE IF NOT EXISTS decisions (
    token TEXT PRIMARY KEY REFERENCES leases(token), outcome TEXT NOT NULL,
    delay INTEGER NOT NULL, committed INTEGER NOT NULL, event INTEGER REFERENCES journal(seq)
);
CREATE TABLE IF NOT EXISTS transfers (
    id TEXT PRIMARY KEY, band TEXT NOT NULL REFERENCES routes(band),
    origin TEXT NOT NULL, target TEXT NOT NULL, epoch INTEGER NOT NULL,
    fence INTEGER NOT NULL, digest TEXT NOT NULL, opened INTEGER NOT NULL,
    activated INTEGER, volume TEXT
);
CREATE INDEX IF NOT EXISTS transfers_opened ON transfers(opened DESC);
CREATE TABLE IF NOT EXISTS fairness (
    band TEXT PRIMARY KEY REFERENCES routes(band), repair_run INTEGER NOT NULL DEFAULT 0
);
'''

# 依赖新增列的索引在迁移完成后再创建。
KIND_INDEX = 'CREATE INDEX IF NOT EXISTS jobs_band_kind ON jobs(band,state,kind,seq)'

# 既有库的增量迁移：旧请求一律按普通整理处理。
MIGRATIONS = (
    "ALTER TABLE jobs ADD COLUMN kind TEXT NOT NULL DEFAULT 'ordinary' "
    "CHECK(kind IN ('ordinary','repair'))",
)


def initialize():
    bootstrap(SCHEMA)
    with closing(connect()) as db:
        columns = {row['name'] for row in db.execute('PRAGMA table_info(jobs)')}
    if 'kind' not in columns:
        for statement in MIGRATIONS:
            with closing(connect()) as db:
                db.execute(statement)
    with closing(connect()) as db:
        db.execute(KIND_INDEX)
    with transaction(write=True) as db:
        db.executemany('INSERT OR IGNORE INTO routes VALUES (?,\'reed\',1)', [(band,) for band in BANDS])
        db.executemany('INSERT OR IGNORE INTO fairness(band,repair_run) VALUES (?,0)',
                       [(band,) for band in BANDS])
