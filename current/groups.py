import secrets

from . import journal, pool_client, routes
from .clock import milliseconds
from .config import BANDS, POOLS
from .database import transaction
from .errors import Fault
from .inputs import choice, selections


def request(data):
    bands = selections(data.get('bands'), '条带', BANDS, 2, 3)
    target = choice(data.get('target'), '候选线路', POOLS)
    with transaction(write=True) as db:
        current = {band: routes.lookup(db, band) for band in bands}
        if all(current[band]['pool'] == target for band in bands):
            landed = _landed_group(db, bands, target, current)
            if landed is not None:
                return receipt(db, landed, replay=True)
        owner = [band for band in bands if current[band]['pool'] == target]
        if owner:
            raise Fault(409, 'already_owner', '部分条带已在该候选线路，请选择同一候选线路的条带',
                        {'bands':owner})
        fence, digest = journal.head(db)
        pending = _open_group(db, bands, target, current, fence)
        if pending is not None:
            return receipt(db, pending, replay=True)
        group_id = secrets.token_hex(12)
        db.execute('INSERT INTO transfer_groups(id,target,fence,digest,opened) VALUES(?,?,?,?,?)',
                   (group_id, target, fence, digest, milliseconds()))
        db.executemany('INSERT INTO group_bands(group_id,band,origin,epoch) VALUES(?,?,?,?)',
                       [(group_id, band, current[band]['pool'], current[band]['epoch']) for band in bands])
        return receipt(db, group_id, replay=False)


def fetch(db, group_id):
    row = db.execute('SELECT * FROM transfer_groups WHERE id=?', (group_id,)).fetchone()
    if not row:
        raise Fault(404, 'unknown_group', '找不到成组交接申请')
    return row


def members(db, group_id):
    return db.execute('SELECT * FROM group_bands WHERE group_id=? ORDER BY rowid', (group_id,)).fetchall()


def receipt(db, group_id, replay=False):
    group = fetch(db, group_id)
    rows = []
    for member in members(db, group_id):
        route = routes.lookup(db, member['band'])
        rows.append({'band':member['band'], 'origin':member['origin'], 'epoch':member['epoch'],
                     'target':group['target'], 'landed':member['landed'],
                     'pool':route['pool'], 'now_epoch':route['epoch']})
    pools = {row['pool'] for row in rows}
    phase = 'new' if pools == {group['target']} else 'old' if pools == {row['origin'] for row in rows} else 'mixed'
    return {'id':group['id'], 'target':group['target'], 'fence':group['fence'], 'digest':group['digest'],
            'opened':group['opened'], 'activated':group['activated'], 'volume':group['volume'],
            'bands':rows, 'phase':phase, 'replay':replay}


def activate(group_id):
    with transaction() as db:
        original = fetch(db, group_id)
        if original['activated'] is not None:
            return receipt(db, group_id, replay=True)
    proof = pool_client.witness(original['target'], original['fence'])
    with transaction(write=True) as db:
        group = fetch(db, group_id)
        if group['activated'] is not None:
            return receipt(db, group_id, replay=True)
        rows = members(db, group_id)
        affected = []
        for member in rows:
            route = routes.lookup(db, member['band'])
            if route['epoch'] != member['epoch']:
                affected.append({'band':member['band'], 'expected':member['epoch'], 'actual':route['epoch']})
        if affected:
            labels = ', '.join(item['band'] for item in affected)
            untouched = [member['band'] for member in rows if member['band'] not in {x['band'] for x in affected}]
            raise Fault(409, 'group_stale', f'条带 {labels} 的线路代次已被其他交接改变，本组未生效',
                        {'group':group_id, 'bands':[item['band'] for item in affected],
                         'affected':affected, 'unaffected':untouched})
        if proof['status'] != 'ready' or proof.get('digest') != group['digest']:
            raise Fault(409, 'candidate_unverified', '候选卷尚未通过整组前缀核对',
                        {'group':group_id, 'bands':[member['band'] for member in rows],
                         'status':proof.get('status')})
        landed = milliseconds()
        for member in rows:
            routes.promote(db, member['band'], group['target'], member['epoch'] + 1)
            db.execute('UPDATE group_bands SET landed=?,landed_at=? WHERE group_id=? AND band=?',
                       (member['epoch'] + 1, landed, group_id, member['band']))
        db.execute('UPDATE transfer_groups SET activated=?,volume=? WHERE id=?',
                   (landed, proof['volume'], group_id))
        return receipt(db, group_id, replay=False)


def snapshot(group_id):
    with transaction() as db:
        return receipt(db, group_id)


def recent(db, limit=12):
    groups = db.execute('SELECT id FROM transfer_groups ORDER BY opened DESC,rowid DESC LIMIT ?',
                        (limit,)).fetchall()
    return [receipt(db, row['id']) for row in groups]


def _open_group(db, bands, target, current, fence):
    """同一组条带、同一候选和同一前缀尚未放行的申请视为原申请的重发。"""
    for group in db.execute('SELECT id,fence FROM transfer_groups WHERE target=? AND activated IS NULL '
                            'ORDER BY opened DESC,rowid DESC', (target,)).fetchall():
        rows = members(db, group['id'])
        same = ([row['band'] for row in rows] == bands and group['fence'] == fence
                and all(row['origin'] == current[row['band']]['pool']
                        and row['epoch'] == current[row['band']]['epoch'] for row in rows))
        if same:
            return group['id']
    return None


def _landed_group(db, bands, target, current):
    for group in db.execute('SELECT id FROM transfer_groups WHERE target=? AND activated IS NOT NULL '
                            'ORDER BY opened DESC,rowid DESC', (target,)).fetchall():
        rows = members(db, group['id'])
        same = ([row['band'] for row in rows] == bands
                and all(row['landed'] is not None and current[row['band']]['epoch'] == row['landed']
                        for row in rows))
        if same:
            return group['id']
    return None
