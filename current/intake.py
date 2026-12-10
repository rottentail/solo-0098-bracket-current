from . import bell, journal
from .clock import milliseconds
from .config import BANDS, KINDS
from .database import transaction
from .errors import Fault
from .inputs import choice, label


def submit(data):
    sender = label(data.get('sender'), '发布者')
    key = label(data.get('key'), '重投键')
    band = choice(data.get('band'), '条带', BANDS)
    item = label(data.get('item'), '索引片段')
    # 缺省与旧请求都按普通整理处理；只有显式登记的热索引补修进入补修队列。
    kind = choice(data.get('kind', 'ordinary'), '整理类别', KINDS)
    with transaction(write=True) as db:
        previous = db.execute('SELECT * FROM jobs WHERE sender=? AND key=?', (sender, key)).fetchone()
        if previous:
            if (previous['band'], previous['item']) != (band, item):
                raise Fault(409, 'intake_conflict', '该重投键已有不同内容')
            return {'id': previous['seq'], 'replay': True}
        position = journal.append(db, {'kind':'intake', 'sender':sender, 'key':key, 'band':band,
                                       'item':item, 'sort':kind})
        db.execute('INSERT INTO jobs(seq,sender,key,band,item,state,ready_at,kind) '
                   'VALUES(?,?,?,?,?,\'ready\',?,?)',
                   (position, sender, key, band, item, milliseconds(), kind))
    bell.ring()
    return {'id': position, 'replay': False}
