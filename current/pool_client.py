from concurrent.futures import ThreadPoolExecutor

from .config import POOL_URLS
from .transport import exchange


def witness(pool, fence=None):
    suffix = '' if fence is None else f'?fence={fence}'
    try:
        status, proof = exchange(POOL_URLS[pool], '/witness' + suffix)
    except (OSError, ValueError):
        return {'status': 'offline', 'pool': pool}
    if status != 200 or proof.get('pool') != pool:
        return {'status': 'offline', 'pool': pool}
    return proof


def both(fence):
    with ThreadPoolExecutor(max_workers=2) as workers:
        return list(workers.map(lambda pool: witness(pool, fence), POOL_URLS))


def withdrawal(pool, wid):
    try:
        status, receipt = exchange(POOL_URLS[pool], f'/withdrawals/{wid}', timeout=3)
    except (OSError, ValueError):
        return {'pool': pool, 'status': 'offline', 'receipt': None}
    if status == 404:
        return {'pool': pool, 'status': 'missing', 'receipt': None}
    if status != 200 or not isinstance(receipt, dict) or receipt.get('id') != wid:
        return {'pool': pool, 'status': 'unavailable', 'receipt': None}
    return {'pool': pool, 'status': 'ready',
            'volume': receipt.get('volume'), 'head': receipt.get('head'), 'receipt': receipt}


def withdrawal_both(wid):
    with ThreadPoolExecutor(max_workers=2) as workers:
        return list(workers.map(lambda pool: withdrawal(pool, wid), POOL_URLS))
