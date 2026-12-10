import secrets

from .database import bootstrap, connect, transaction

SCHEMA = '''
CREATE TABLE IF NOT EXISTS identity (slot INTEGER PRIMARY KEY CHECK(slot=1), volume TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS copied (seq INTEGER PRIMARY KEY, digest TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS inbox (
    id INTEGER PRIMARY KEY, sender TEXT NOT NULL, key TEXT NOT NULL,
    band TEXT NOT NULL, item TEXT NOT NULL, root INTEGER NOT NULL DEFAULT 0,
    parent INTEGER, redispatch_op TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS inbox_intake_key ON inbox(sender,key) WHERE parent IS NULL;
CREATE TABLE IF NOT EXISTS finished (job INTEGER PRIMARY KEY REFERENCES inbox(id),
    event INTEGER UNIQUE NOT NULL, outcome TEXT NOT NULL, attempt INTEGER NOT NULL,
    pool TEXT NOT NULL, epoch INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS redispatches (
    op TEXT PRIMARY KEY, origin INTEGER NOT NULL, derived INTEGER NOT NULL,
    item TEXT NOT NULL, event INTEGER UNIQUE NOT NULL
);
CREATE INDEX IF NOT EXISTS redispatches_origin ON redispatches(origin);
'''

# 旧版 inbox 的表级 UNIQUE(sender,key) 随旧表移除；finished 先转存再随外键重建。
MIGRATION_INBOX = '''
CREATE TABLE finished_old AS SELECT * FROM finished;
CREATE TABLE inbox_new (
    id INTEGER PRIMARY KEY, sender TEXT NOT NULL, key TEXT NOT NULL,
    band TEXT NOT NULL, item TEXT NOT NULL, root INTEGER NOT NULL DEFAULT 0,
    parent INTEGER, redispatch_op TEXT
);
INSERT INTO inbox_new(id,sender,key,band,item,root)
SELECT id,sender,key,band,item,id FROM inbox;
DROP TABLE finished;
DROP TABLE inbox;
ALTER TABLE inbox_new RENAME TO inbox;
CREATE TABLE finished (job INTEGER PRIMARY KEY REFERENCES inbox(id),
    event INTEGER UNIQUE NOT NULL, outcome TEXT NOT NULL, attempt INTEGER NOT NULL,
    pool TEXT NOT NULL, epoch INTEGER NOT NULL);
INSERT INTO finished SELECT * FROM finished_old;
DROP TABLE finished_old;
'''


def inbox_columns():
    connection = connect()
    try:
        return {row[1] for row in connection.execute('PRAGMA table_info(inbox)')}
    finally:
        connection.close()


def initialize():
    legacy = bool(inbox_columns()) and not {'root', 'parent', 'redispatch_op'} <= inbox_columns()
    if legacy:
        with transaction(write=True) as db:
            db.executescript(MIGRATION_INBOX)
    bootstrap(SCHEMA)
    with transaction(write=True) as db:
        db.execute('INSERT OR IGNORE INTO identity VALUES(1,?)', (secrets.token_hex(8),))
