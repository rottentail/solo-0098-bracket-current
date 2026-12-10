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
CREATE TABLE IF NOT EXISTS transfer_groups (
    id TEXT PRIMARY KEY, target TEXT NOT NULL,
    fence INTEGER NOT NULL, digest TEXT NOT NULL, opened INTEGER NOT NULL,
    activated INTEGER, volume TEXT
);
CREATE TABLE IF NOT EXISTS group_bands (
    group_id TEXT NOT NULL REFERENCES transfer_groups(id),
    band TEXT NOT NULL REFERENCES routes(band),
    origin TEXT NOT NULL, epoch INTEGER NOT NULL, landed INTEGER, landed_at INTEGER,
    PRIMARY KEY(group_id, band)
);
CREATE INDEX IF NOT EXISTS groups_opened ON transfer_groups(opened DESC);
'''


def initialize():
    bootstrap(SCHEMA)
    with transaction(write=True) as db:
        db.executemany('INSERT OR IGNORE INTO routes VALUES (?,\'reed\',1)', [(band,) for band in BANDS])
