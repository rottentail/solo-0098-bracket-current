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
    root INTEGER NOT NULL DEFAULT 0, parent INTEGER, redispatch_op TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS jobs_intake_key ON jobs(sender,key) WHERE parent IS NULL;
CREATE INDEX IF NOT EXISTS jobs_band ON jobs(band,state,seq);
CREATE INDEX IF NOT EXISTS jobs_lineage ON jobs(root,parent);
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
CREATE TABLE IF NOT EXISTS redispatches (
    op TEXT PRIMARY KEY, origin INTEGER NOT NULL REFERENCES jobs(seq),
    derived INTEGER NOT NULL REFERENCES jobs(seq), item TEXT NOT NULL,
    opened INTEGER NOT NULL, event INTEGER NOT NULL REFERENCES journal(seq)
);
CREATE INDEX IF NOT EXISTS redispatches_origin ON redispatches(origin,opened);
'''

# 旧版 jobs 的表级 UNIQUE(sender,key) 与 jobs_band 索引随旧表一并移除；
# 引用 jobs 的 leases/decisions 先转存，外键重建后原样回填。
MIGRATION = '''
CREATE TABLE leases_old AS SELECT * FROM leases;
CREATE TABLE decisions_old AS SELECT * FROM decisions;
CREATE TABLE jobs_new (
    seq INTEGER PRIMARY KEY REFERENCES journal(seq) DEFERRABLE INITIALLY DEFERRED,
    sender TEXT NOT NULL, key TEXT NOT NULL, band TEXT NOT NULL REFERENCES routes(band),
    item TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('ready','leased','done','failed')),
    ready_at INTEGER NOT NULL, attempt INTEGER NOT NULL DEFAULT 0,
    root INTEGER NOT NULL DEFAULT 0, parent INTEGER, redispatch_op TEXT
);
INSERT INTO jobs_new(seq,sender,key,band,item,state,ready_at,attempt,root,parent,redispatch_op)
SELECT seq,sender,key,band,item,state,ready_at,attempt,seq,NULL,NULL FROM jobs;
DROP TABLE decisions;
DROP TABLE leases;
DROP TABLE jobs;
ALTER TABLE jobs_new RENAME TO jobs;
CREATE TABLE leases (
    token TEXT PRIMARY KEY, job INTEGER NOT NULL REFERENCES jobs(seq),
    pool TEXT NOT NULL, epoch INTEGER NOT NULL, attempt INTEGER NOT NULL,
    issued INTEGER NOT NULL, deadline INTEGER NOT NULL,
    UNIQUE(job,attempt)
);
CREATE TABLE decisions (
    token TEXT PRIMARY KEY REFERENCES leases(token), outcome TEXT NOT NULL,
    delay INTEGER NOT NULL, committed INTEGER NOT NULL, event INTEGER REFERENCES journal(seq)
);
INSERT INTO leases SELECT * FROM leases_old;
INSERT INTO decisions SELECT * FROM decisions_old;
DROP TABLE leases_old;
DROP TABLE decisions_old;
'''


def jobs_columns():
    connection = connect()
    try:
        return {row[1] for row in connection.execute('PRAGMA table_info(jobs)')}
    finally:
        connection.close()


def initialize():
    legacy_jobs = bool(jobs_columns()) and not {'root', 'parent', 'redispatch_op'} <= jobs_columns()
    if legacy_jobs:
        # 先把旧 jobs 迁到新形状，SCHEMA 中的部分唯一索引才能在统一结构上创建。
        with transaction(write=True) as db:
            db.executescript(MIGRATION)
    bootstrap(SCHEMA)
    with transaction(write=True) as db:
        db.executemany('INSERT OR IGNORE INTO routes VALUES (?,\'reed\',1)', [(band,) for band in BANDS])
