from .codec import START_HASH, encode, extend
from .config import POOL
from .database import transaction


def tail(db):
    row = db.execute('SELECT * FROM copied ORDER BY seq DESC LIMIT 1').fetchone()
    return (row['seq'], row['digest']) if row else (0, START_HASH)


def offset():
    with transaction() as db:
        return tail(db)[0]


def apply(batch):
    with transaction(write=True) as db:
        position, digest = tail(db)
        for entry in batch:
            event = entry['event']
            expected = extend(digest, encode(event))
            if entry['seq'] != position + 1 or entry['digest'] != expected:
                raise ValueError('镜像日志前缀不连续')
            position += 1
            digest = expected
            if event['kind'] == 'intake':
                db.execute('INSERT INTO inbox(id,sender,key,band,item,root) VALUES(?,?,?,?,?,?)',
                           (position, event['sender'], event['key'], event['band'], event['item'], position))
            elif event['kind'] == 'redispatch':
                db.execute('INSERT INTO inbox(id,sender,key,band,item,root,parent,redispatch_op) '
                           'VALUES(?,?,?,?,?,?,?,?)',
                           (position, event['sender'], event['key'], event['band'], event['item'],
                            event['root'], event['parent'], event['op']))
                db.execute('INSERT INTO redispatches(op,origin,derived,item,event) VALUES(?,?,?,?,?)',
                           (event['op'], event['origin'], position, event['item'], position))
            elif event['kind'] == 'finish':
                db.execute('INSERT INTO finished VALUES(?,?,?,?,?,?)',
                           (event['job'], position, event['outcome'], event['attempt'], event['pool'], event['epoch']))
            else:
                raise ValueError('不支持的镜像事件')
            db.execute('INSERT INTO copied VALUES(?,?)', (position, digest))


def witness(fence, include_counts):
    with transaction() as db:
        position, last = tail(db)
        volume = db.execute('SELECT volume FROM identity').fetchone()[0]
        result = {'pool':POOL, 'volume':volume, 'head':position, 'fence':fence,
                  'status':'ready', 'digest':last}
        if fence is not None and fence != position:
            row = db.execute('SELECT digest FROM copied WHERE seq=?', (fence,)).fetchone()
            result['digest'] = START_HASH if fence == 0 else row[0] if row else None
            if result['digest'] is None:
                result['status'] = 'behind'
        if include_counts:
            boundary = position if fence is None else fence
            result['accepted'] = db.execute('SELECT COUNT(*) FROM inbox WHERE id<=?', (boundary,)).fetchone()[0]
            result['finished'] = db.execute('SELECT COUNT(*) FROM finished WHERE event<=?', (boundary,)).fetchone()[0]
            result['redispatched'] = db.execute('SELECT COUNT(*) FROM redispatches WHERE event<=?', (boundary,)).fetchone()[0]
        return result
