import re

from . import mirror
from .errors import Fault
from .inputs import query_integer

WITHDRAWAL_PATH = re.compile(r'^/withdrawals/([0-9a-f]{24})$')


def handle(method, route, query, _body):
    if method == 'GET' and route == '/witness':
        fence = query_integer(query['fence'], '核对线', 0, 2**63-1) if 'fence' in query else None
        return mirror.witness(fence, include_counts=fence is not None)
    match = WITHDRAWAL_PATH.fullmatch(route)
    if method == 'GET' and match:
        return mirror.withdrawal_receipt(match[1])
    raise Fault(404, 'unknown_route', '找不到该镜像入口')
