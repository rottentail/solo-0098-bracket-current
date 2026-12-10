from . import bell, dependencies, journal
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
    refs = dependencies.parse(dependencies.field_value(data))
    with transaction(write=True) as db:
        previous = db.execute('SELECT * FROM jobs WHERE sender=? AND key=?', (sender, key)).fetchone()
        if previous:
            if (previous['band'], previous['item']) != (band, item):
                raise Fault(409, 'intake_conflict', '该重投键已有不同内容')
            if dependencies.stored(db, previous['seq']) != refs:
                raise Fault(409, 'intake_conflict',
                            '该重投键已固定前置请求列表，重投不得改变前置列表')
            return {'id': previous['seq'], 'replay': True}
        dependencies.validate_receipts(db, sender, refs)
        position = journal.append(db, {'kind': 'intake', 'sender': sender, 'key': key,
                                       'band': band, 'item': item, 'depends_on': list(refs)})
        db.execute('INSERT INTO jobs(seq,sender,key,band,item,state,ready_at) VALUES(?,?,?,?,?,\'ready\',?)',
                   (position, sender, key, band, item, milliseconds()))
        dependencies.register_edges(db, position, refs)
    bell.ring()
    return {'id': position, 'replay': False}
