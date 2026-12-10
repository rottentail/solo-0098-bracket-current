from . import bell, journal, waiting
from .clock import milliseconds
from .config import BANDS
from .database import transaction
from .errors import Fault
from .inputs import choice, label


def submit(data):
    sender = label(data.get('sender'), '发布者')
    key = label(data.get('key'), '重投键')
    band = choice(data.get('band'), '条带', BANDS)
    item = label(data.get('item'), '索引片段')
    with transaction(write=True) as db:
        previous = db.execute('SELECT * FROM jobs WHERE sender=? AND key=?', (sender, key)).fetchone()
        if previous:
            if (previous['band'], previous['item']) != (band, item):
                raise Fault(409, 'intake_conflict', '该重投键已有不同内容')
            return {'id': previous['seq'], 'replay': True}
        position = journal.append(db, {'kind':'intake', 'sender':sender, 'key':key, 'band':band, 'item':item})
        db.execute('INSERT INTO jobs(seq,sender,key,band,item,state,ready_at) VALUES(?,?,?,?,?,\'ready\',?)',
                   (position, sender, key, band, item, milliseconds()))
    bell.ring()
    waiting.notify(band)
    return {'id': position, 'replay': False}
