import secrets

from .database import bootstrap, transaction

SCHEMA = '''
CREATE TABLE IF NOT EXISTS identity (slot INTEGER PRIMARY KEY CHECK(slot=1), volume TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS copied (seq INTEGER PRIMARY KEY, digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS inbox (id INTEGER PRIMARY KEY, sender TEXT NOT NULL, key TEXT NOT NULL,
    band TEXT NOT NULL, item TEXT NOT NULL, UNIQUE(sender,key));
CREATE TABLE IF NOT EXISTS finished (job INTEGER PRIMARY KEY REFERENCES inbox(id),
    event INTEGER UNIQUE NOT NULL, outcome TEXT NOT NULL, attempt INTEGER NOT NULL,
    pool TEXT NOT NULL, epoch INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS withdrawals (
    id TEXT PRIMARY KEY, sender TEXT NOT NULL, band TEXT NOT NULL,
    lo INTEGER NOT NULL, hi INTEGER NOT NULL, journal_seq INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS withdrawal_items (
    withdrawal TEXT NOT NULL, seq INTEGER NOT NULL,
    verdict TEXT NOT NULL, reason TEXT NOT NULL,
    PRIMARY KEY(withdrawal, seq)
);
CREATE INDEX IF NOT EXISTS withdrawal_items_seq ON withdrawal_items(seq);
'''


def initialize():
    bootstrap(SCHEMA)
    with transaction(write=True) as db:
        db.execute('INSERT OR IGNORE INTO identity VALUES(1,?)', (secrets.token_hex(8),))
