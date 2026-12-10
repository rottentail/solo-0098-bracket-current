"""前置（bracket）依赖：登记时引用同一发布者已收回执的请求。

依赖边只指向更早登记、已有接收号的任务，因此图天然无环。
子请求照常登记并取得回执；领取时要求全部前置成功，且最后一个前置的
终止结果已经进入当前发放线路可核对的日志前缀。任一前置终止失败后，
子请求被永久阻塞，阻塞原因可经 ``GET /api/job/{id}`` 查明。
"""
import re

from .errors import Fault

MAX_DEPENDENCIES = 16
DEPENDENCY_FIELDS = ('depends_on', 'dependencies', 'prerequisites', 'prerequisite',
                     'depends', 'deps', 'requires', 'require')
REFERENCE_KEYS = ('id', 'seq', 'receipt', 'receipt_id', 'job', 'job_id', 'ref')
DIGITS = re.compile(r'[0-9]{1,18}\Z')


def field_value(data):
    for name in DEPENDENCY_FIELDS:
        if name in data and data[name] is not None:
            return data[name]
    return ()


def _reference(value):
    if type(value) is int and not isinstance(value, bool):
        number = value
    elif isinstance(value, str) and DIGITS.fullmatch(value):
        number = int(value)
    elif isinstance(value, dict):
        for key in REFERENCE_KEYS:
            if key in value:
                return _reference(value[key])
        raise Fault(400, 'invalid_dependency', '前置引用必须是接收号或含接收号的对象')
    else:
        raise Fault(400, 'invalid_dependency', '前置请求引用必须是接收号整数')
    if not 1 <= number <= 2**63 - 1:
        raise Fault(400, 'invalid_dependency', '前置接收号超出允许范围')
    return number


def parse(value):
    """把请求中的前置列表规范化为去重、升序的接收号元组。"""
    if value is None or value == ():
        return ()
    if isinstance(value, (int, str, dict)):
        value = [value]
    if not isinstance(value, list):
        raise Fault(400, 'invalid_dependency', '前置请求列表必须是接收号数组')
    refs = sorted({_reference(item) for item in value})
    if len(refs) > MAX_DEPENDENCIES:
        raise Fault(400, 'invalid_dependency', f'单个请求最多引用 {MAX_DEPENDENCIES} 个前置')
    return tuple(refs)


def stored(db, job):
    rows = db.execute('SELECT prerequisite FROM job_deps WHERE job=? ORDER BY prerequisite', (job,)).fetchall()
    return tuple(row['prerequisite'] for row in rows)


def register_edges(db, job, refs):
    db.executemany('INSERT INTO job_deps(job, prerequisite) VALUES(?,?)',
                   [(job, ref) for ref in refs])


def validate_receipts(db, sender, refs):
    """所有前置必须存在，且属于同一发布者（即该发布者已收到过回执）。"""
    for ref in refs:
        row = db.execute('SELECT sender FROM jobs WHERE seq=?', (ref,)).fetchone()
        if row is None:
            raise Fault(404, 'dependency_not_found', f'前置请求 #{ref} 没有接收回执，不能引用')
        if row['sender'] != sender:
            raise Fault(409, 'dependency_sender_mismatch',
                        f'前置请求 #{ref} 属于其他发布者，只能引用同一发布者的回执')


def statuses(db, job):
    """返回每个前置的持久状态与终止事件位置。"""
    rows = db.execute('''
        SELECT p.seq AS id, p.sender AS sender, p.band AS band, p.item AS item,
               p.state AS state, p.attempt AS attempt,
               dc.outcome AS outcome, dc.event AS finish_event
        FROM job_deps d
        JOIN jobs p ON p.seq = d.prerequisite
        LEFT JOIN leases pl ON pl.job = p.seq AND pl.attempt = p.attempt
        LEFT JOIN decisions dc ON dc.token = pl.token
        WHERE d.job = ?
        ORDER BY p.seq
    ''', (job,)).fetchall()
    result = []
    for row in rows:
        item = dict(row)
        item['satisfied'] = row['state'] == 'done'
        item['failed'] = row['state'] == 'failed' or row['outcome'] == 'failed'
        result.append(item)
    return result


def block(db, job):
    """计算子请求当前的依赖阻塞结论；无依赖时 code 为 none。"""
    deps = statuses(db, job)
    if not deps:
        return {'code': 'none', 'blocked': False, 'reason': None,
                'failed': [], 'pending': [], 'dependencies': []}
    failed = [d['id'] for d in deps if d['failed']]
    pending = [d['id'] for d in deps if not d['satisfied'] and not d['failed']]
    if failed:
        detail = '、'.join(f'#{ref}' for ref in failed)
        reason = (f'前置请求 {detail} 已终止失败，本请求被永久阻塞；'
                  '其他前置即使随后成功也不会放行')
        code = 'dependency_failed'
    elif pending:
        states = '、'.join(f'#{d["id"]}（{d["state"]}）' for d in deps if d['id'] in pending)
        reason = f'等待前置请求 {states} 全部成功后才可领取'
        code = 'dependency_pending'
    else:
        reason = None
        code = 'dependency_ready'
    return {'code': code, 'blocked': code != 'dependency_ready', 'reason': reason,
            'failed': failed, 'pending': pending, 'dependencies': deps}
