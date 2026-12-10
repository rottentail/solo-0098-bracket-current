import secrets

from . import journal, pool_client, routes, waiting
from .clock import milliseconds
from .config import BANDS, POOLS
from .database import transaction
from .errors import Fault
from .inputs import choice


def request(data):
    band = choice(data.get('band'), '条带', BANDS)
    target = choice(data.get('target'), '候选线路', POOLS)
    transfer_id = secrets.token_hex(12)
    with transaction(write=True) as db:
        route = routes.lookup(db, band)
        if route['pool'] == target:
            raise Fault(409, 'already_owner', '候选已经是当前线路')
        fence, digest = journal.head(db)
        db.execute('INSERT INTO transfers(id,band,origin,target,epoch,fence,digest,opened) VALUES(?,?,?,?,?,?,?,?)',
                   (transfer_id, band, route['pool'], target, route['epoch'], fence, digest, milliseconds()))
        return dict(fetch(db, transfer_id))


def fetch(db, transfer_id):
    row = db.execute('SELECT * FROM transfers WHERE id=?', (transfer_id,)).fetchone()
    if not row:
        raise Fault(404, 'unknown_transfer', '找不到交接申请')
    return row


def activate(transfer_id):
    with transaction() as db:
        original = fetch(db, transfer_id)
        if original['activated'] is not None:
            return dict(original)
    proof = pool_client.witness(original['target'], original['fence'])
    with transaction(write=True) as db:
        transfer = fetch(db, transfer_id)
        if transfer['activated'] is not None:
            return dict(transfer)
        route = routes.lookup(db, transfer['band'])
        if route['epoch'] != transfer['epoch']:
            raise Fault(409, 'stale_transfer', '线路代次已变化，请重新申请')
        if proof['status'] != 'ready' or proof.get('digest') != transfer['digest']:
            raise Fault(409, 'candidate_unverified', '候选卷尚未通过本次前缀核对')
        routes.promote(db, transfer['band'], transfer['target'], transfer['epoch'] + 1)
        db.execute('UPDATE transfers SET activated=?,volume=? WHERE id=?',
                   (milliseconds(), proof['volume'], transfer_id))
        result = dict(fetch(db, transfer_id))
    waiting.notify(transfer['band'])
    return result
