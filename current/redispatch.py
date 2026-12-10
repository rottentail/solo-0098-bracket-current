from . import bell, journal
from .clock import milliseconds
from .database import transaction
from .errors import Fault
from .inputs import label


def redispatch(data):
    """从一条已终止记录发起重派：同一操作号幂等，改写处理项生成一笔派生请求。"""
    op = label(data.get('op'), '操作号')
    origin_seq = label(data.get('id'), '终止记录号')
    if not origin_seq.isdigit():
        raise Fault(400, 'invalid_label', '终止记录号必须为正整数')
    origin_seq = int(origin_seq)
    item_override = data.get('item')
    if item_override is not None:
        item_override = label(item_override, '修订处理项')
    with transaction(write=True) as db:
        existing = db.execute('SELECT * FROM redispatches WHERE op=?', (op,)).fetchone()
        if existing:
            origin = db.execute('SELECT * FROM jobs WHERE seq=?', (existing['origin'],)).fetchone()
            replay = {'op': op, 'id': existing['derived'], 'origin': existing['origin'],
                      'replay': True, 'item': existing['item'], 'event': existing['event']}
            if origin_seq != existing['origin'] or (item_override is not None
                                                    and item_override != existing['item']):
                raise Fault(409, 'op_conflict', '同一操作号已绑定不同的重派内容', replay)
            return replay
        origin = db.execute('SELECT * FROM jobs WHERE seq=?', (origin_seq,)).fetchone()
        if origin is None:
            raise Fault(404, 'unknown_job', '找不到终止记录')
        if origin['state'] != 'failed':
            raise Fault(409, 'not_terminated', '只有已终止的请求可以重派')
        revised = item_override or origin['item']
        root = origin['root'] or origin['seq']
        event = journal.append(db, {'kind': 'redispatch', 'op': op, 'origin': origin['seq'],
                                    'sender': origin['sender'], 'key': origin['key'],
                                    'band': origin['band'], 'item': revised,
                                    'parent': origin['seq'], 'root': root})
        now = milliseconds()
        db.execute('INSERT INTO jobs(seq,sender,key,band,item,state,ready_at,root,parent,redispatch_op) '
                   "VALUES(?,?,?,?,?,'ready',?,?,?,?)",
                   (event, origin['sender'], origin['key'], origin['band'], revised, now,
                    root, origin['seq'], op))
        db.execute('INSERT INTO redispatches VALUES(?,?,?,?,?,?)',
                   (op, origin['seq'], event, revised, now, event))
    bell.ring()
    return {'op': op, 'id': event, 'origin': origin_seq, 'replay': False,
            'item': revised, 'event': event}
