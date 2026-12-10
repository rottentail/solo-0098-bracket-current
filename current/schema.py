from .config import BANDS
from .database import bootstrap, closing, connect, transaction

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
    item TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('ready','leased','done','failed','withdrawn')),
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
CREATE TABLE IF NOT EXISTS withdrawals (
    id TEXT PRIMARY KEY,
    sender TEXT NOT NULL,
    key TEXT NOT NULL,
    band TEXT NOT NULL REFERENCES routes(band),
    lo INTEGER NOT NULL,
    hi INTEGER NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    opened INTEGER NOT NULL,
    settled INTEGER NOT NULL,
    journal_seq INTEGER REFERENCES journal(seq),
    scope_count INTEGER NOT NULL DEFAULT 0,
    withdrawn_count INTEGER NOT NULL DEFAULT 0,
    kept_count INTEGER NOT NULL DEFAULT 0,
    UNIQUE(sender,key)
);
CREATE TABLE IF NOT EXISTS withdrawal_items (
    withdrawal TEXT NOT NULL REFERENCES withdrawals(id),
    seq INTEGER NOT NULL REFERENCES jobs(seq),
    verdict TEXT NOT NULL CHECK(verdict IN ('withdrawn','kept')),
    reason TEXT NOT NULL,
    job_state TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0,
    lease_pool TEXT,
    lease_epoch INTEGER,
    lease_attempt INTEGER,
    lease_issued INTEGER,
    lease_deadline INTEGER,
    lease_live INTEGER,
    outcome TEXT,
    result_event INTEGER,
    PRIMARY KEY(withdrawal, seq)
);
CREATE INDEX IF NOT EXISTS withdrawal_items_seq ON withdrawal_items(seq);
'''

JOBS_COLUMNS = '''
    seq INTEGER PRIMARY KEY REFERENCES journal(seq) DEFERRABLE INITIALLY DEFERRED,
    sender TEXT NOT NULL, key TEXT NOT NULL, band TEXT NOT NULL REFERENCES routes(band),
    item TEXT NOT NULL, state TEXT NOT NULL CHECK(state IN ('ready','leased','done','failed','withdrawn')),
    ready_at INTEGER NOT NULL, attempt INTEGER NOT NULL DEFAULT 0,
    UNIQUE(sender,key)
'''

def migrate_jobs_state(db):
    """Rebuild jobs when an older CHECK constraint lacks the withdrawn state."""
    row = db.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name='jobs'").fetchone()
    if row is None or 'withdrawn' in (row[0] or ''):
        return
    # PRAGMA foreign_keys is a no-op inside a transaction; this connection is autocommit.
    db.execute('PRAGMA foreign_keys=OFF')
    db.execute('BEGIN')
    try:
        db.execute('CREATE TABLE jobs_new (' + JOBS_COLUMNS + ')')
        db.execute('INSERT INTO jobs_new(seq,sender,key,band,item,state,ready_at,attempt) '
                   'SELECT seq,sender,key,band,item,state,ready_at,attempt FROM jobs')
        db.execute('DROP TABLE jobs')
        db.execute('ALTER TABLE jobs_new RENAME TO jobs')
        db.execute('CREATE INDEX jobs_band ON jobs(band,state,seq)')
        db.commit()
    except BaseException:
        db.rollback()
        raise
    finally:
        db.execute('PRAGMA foreign_keys=ON')


def initialize():
    bootstrap(SCHEMA)
    with closing(connect()) as db:
        migrate_jobs_state(db)
    with transaction(write=True) as db:
        db.executemany('INSERT OR IGNORE INTO routes VALUES (?,\'reed\',1)', [(band,) for band in BANDS])
