import re

from . import issuing, intake, journal, observatory, disposition, transfers, withdrawals
from .errors import Fault
from .inputs import query_integer

PUBLIC = {
    ('GET', '/api/state'): lambda _: observatory.state(),
    ('GET', '/api/reconcile'): lambda _: observatory.reconcile(),
    ('GET', '/api/withdrawals'): lambda _: withdrawals.list_recent(),
    ('POST', '/api/intake'): intake.submit,
    ('POST', '/api/claim'): issuing.claim,
    ('POST', '/api/settle'): disposition.settle,
    ('POST', '/api/crossings'): transfers.request,
    ('POST', '/api/withdrawals'): withdrawals.submit,
    # 动作式别名，与 intake/claim/settle/crossings 的动词风格保持一致。
    ('POST', '/api/withdraw'): withdrawals.submit,
}

JOB_PATH = re.compile(r'/api/job/(\d{1,18})')
CROSSING_ACTIVATE = re.compile(r'/api/crossings/([0-9a-f]{24})/activate')
WITHDRAWAL_PATH = re.compile(r'/api/withdrawals/([0-9a-f]{24})(/replicas)?')


def handle(method, route, query, body):
    action = PUBLIC.get((method, route))
    if action:
        return action(body)
    match = JOB_PATH.fullmatch(route)
    if method == 'GET' and match:
        return observatory.job(int(match[1]))
    match = CROSSING_ACTIVATE.fullmatch(route)
    if method == 'POST' and match:
        return transfers.activate(match[1])
    match = WITHDRAWAL_PATH.fullmatch(route)
    if method == 'GET' and match:
        wid = match[1]
        if match[2]:
            return withdrawals.replicas(wid)
        return withdrawals.get(wid)
    if method == 'GET' and route == '/journal':
        after = query_integer(query.get('after', '0'), '日志位置', 0, 2**63-1)
        limit = query_integer(query.get('limit', '128'), '页长', 1, 128)
        return {'entries': journal.page(after, limit)}
    raise Fault(404, 'unknown_route', '找不到该服务入口')
