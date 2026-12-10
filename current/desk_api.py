import re

from . import issuing, intake, journal, observatory, disposition, groups, transfers
from .errors import Fault
from .inputs import query_integer

PUBLIC = {
    ('GET', '/api/state'): lambda _: observatory.state(),
    ('GET', '/api/reconcile'): lambda _: observatory.reconcile(),
    ('POST', '/api/intake'): intake.submit,
    ('POST', '/api/claim'): issuing.claim,
    ('POST', '/api/settle'): disposition.settle,
    ('POST', '/api/crossings'): transfers.request,
    ('POST', '/api/groups'): groups.request,
}


def handle(method, route, query, body):
    action = PUBLIC.get((method, route))
    if action:
        return action(body)
    match = re.fullmatch(r'/api/job/(\d{1,18})', route)
    if method == 'GET' and match:
        return observatory.job(int(match[1]))
    match = re.fullmatch(r'/api/crossings/([0-9a-f]{24})/activate', route)
    if method == 'POST' and match:
        return transfers.activate(match[1])
    match = re.fullmatch(r'/api/groups/([0-9a-f]{24})', route)
    if method == 'GET' and match:
        return groups.snapshot(match[1])
    match = re.fullmatch(r'/api/groups/([0-9a-f]{24})/activate', route)
    if method == 'POST' and match:
        return groups.activate(match[1])
    if method == 'GET' and route == '/journal':
        after = query_integer(query.get('after', '0'), '日志位置', 0, 2**63-1)
        limit = query_integer(query.get('limit', '128'), '页长', 1, 128)
        return {'entries':journal.page(after, limit)}
    raise Fault(404, 'unknown_route', '找不到该服务入口')
