from . import mirror
from .errors import Fault
from .inputs import query_integer


def handle(method, route, query, _body, _alive=None):
    if method == 'GET' and route == '/witness':
        fence = query_integer(query['fence'], '核对线', 0, 2**63-1) if 'fence' in query else None
        return mirror.witness(fence, include_counts=fence is not None)
    raise Fault(404, 'unknown_route', '找不到该镜像入口')
