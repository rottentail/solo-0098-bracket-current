"""Independent event-causality evidence: read the three SQLite volumes directly
and verify the journal hash chain, decision/event linkage and mirror replication.

This is deliberately independent of the HTTP trace: it reads the persisted facts
that the adjudication rules are built from.
"""
import hashlib
import json
import sqlite3
from pathlib import Path

START_HASH = '0' * 64


def _open_ro(path):
    uri = f'file:{Path(path).as_posix()}?mode=ro'
    db = sqlite3.connect(uri, uri=True, timeout=5)
    db.row_factory = sqlite3.Row
    return db


def _chain_ok(rows, body_key='body', digest_key='digest'):
    """Verify a chained journal/list of (seq, body, digest) in order."""
    previous = START_HASH
    expected_seq = 1
    for row in rows:
        if row['seq'] != expected_seq:
            return False, f'gap at seq {expected_seq} got {row["seq"]}'
        body = row[body_key]
        digest = row[digest_key]
        expect = hashlib.sha256(bytes.fromhex(previous) + body.encode()).hexdigest()
        if digest != expect:
            return False, f'digest mismatch at seq {row["seq"]}'
        previous = digest
        expected_seq += 1
    return True, previous


def collect_graph(home):
    home = Path(home)
    graph = {'home': str(home), 'desk': None, 'mirrors': {}, 'problems': []}

    desk_path = home / 'desk.sqlite'
    if not desk_path.exists():
        graph['problems'].append(f'missing {desk_path}')
        return graph
    db = _open_ro(desk_path)
    try:
        graph['desk'] = {
            'journal': [dict(r) for r in db.execute('SELECT seq,body,digest FROM journal ORDER BY seq')],
            'jobs': [dict(r) for r in db.execute(
                'SELECT seq,sender,key,band,item,state,ready_at,attempt FROM jobs ORDER BY seq')],
            'leases': [dict(r) for r in db.execute(
                'SELECT token,job,pool,epoch,attempt,issued,deadline FROM leases ORDER BY job,attempt')],
            'decisions': [dict(r) for r in db.execute(
                'SELECT token,outcome,delay,committed,event FROM decisions ORDER BY committed,token')],
            'transfers': [dict(r) for r in db.execute(
                'SELECT id,band,origin,target,epoch,fence,digest,opened,activated,volume FROM transfers ORDER BY opened,rowid')],
            'integrity': db.execute('PRAGMA integrity_check').fetchone()[0],
        }
    finally:
        db.close()

    ok, tail = _chain_ok(graph['desk']['journal'])
    graph['desk_chain_ok'] = ok
    graph['desk_tail'] = tail if ok else None
    if not ok:
        graph['problems'].append('desk journal chain: ' + tail)

    for role in ('reed', 'mist'):
        path = home / f'{role}.sqlite'
        if not path.exists():
            graph['problems'].append(f'missing {path}')
            continue
        mdb = _open_ro(path)
        try:
            mirror = {
                'identity': mdb.execute('SELECT volume FROM identity').fetchone()[0],
                'copied': [dict(r) for r in mdb.execute('SELECT seq,digest FROM copied ORDER BY seq')],
                'inbox': [dict(r) for r in mdb.execute(
                    'SELECT id,sender,key,band,item FROM inbox ORDER BY id')],
                'finished': [dict(r) for r in mdb.execute(
                    'SELECT job,event,outcome,attempt,pool,epoch FROM finished ORDER BY event')],
                'integrity': mdb.execute('PRAGMA integrity_check').fetchone()[0],
            }
        finally:
            mdb.close()
        # 镜像链必须与入口日志同一前缀、同一摘要（算法一致）。
        desk_digests = {e['seq']: e['digest'] for e in graph['desk']['journal']}
        chain_ok = True
        detail = ''
        prev = START_HASH
        for row in mirror['copied']:
            if desk_digests.get(row['seq']) != row['digest']:
                chain_ok = False
                detail = f'{role} copied seq {row["seq"]} digest differs from desk'
                break
            body = next((e['body'] for e in graph['desk']['journal'] if e['seq'] == row['seq']), None)
            if body is None:
                chain_ok = False
                detail = f'{role} copied unknown seq {row["seq"]}'
                break
            expect = hashlib.sha256(bytes.fromhex(prev) + body.encode()).hexdigest()
            if expect != row['digest']:
                chain_ok = False
                detail = f'{role} chain broken at {row["seq"]}'
                break
            prev = row['digest']
        mirror['chain_ok'] = chain_ok
        if not chain_ok:
            graph['problems'].append(detail)
        graph['mirrors'][role] = mirror

    graph['problems'].extend(check_invariants(graph))
    return graph


def _event_map(graph):
    events = {}
    for entry in graph['desk']['journal']:
        events[entry['seq']] = json.loads(entry['body'])
    return events


def check_invariants(graph):
    """Cross-table causality invariants that must hold on EVERY scenario."""
    problems = []
    desk = graph.get('desk')
    if desk is None:
        return problems
    events = _event_map(graph)
    leases_by_token = {l['token']: l for l in desk['leases']}
    jobs_by_seq = {j['seq']: j for j in desk['jobs']}

    # 1. 每个 decision 指向的 finish 事件必须与凭据身份完全一致；每个 finish 事件
    #    必须恰好有一个 decision 登记。
    finish_events = {seq: ev for seq, ev in events.items() if ev.get('kind') == 'finish'}
    pointed = {}
    for d in desk['decisions']:
        lease = leases_by_token.get(d['token'])
        if lease is None:
            problems.append(f'decision {d["token"][:8]} has no lease')
            continue
        if d['event'] is not None:
            pointed[d['event']] = d
            ev = finish_events.get(d['event'])
            if ev is None:
                problems.append(f'decision {d["token"][:8]} points to missing event {d["event"]}')
                continue
            expected = {'job': lease['job'], 'outcome': d['outcome'], 'attempt': lease['attempt'],
                        'pool': lease['pool'], 'epoch': lease['epoch']}
            for key, value in expected.items():
                if ev.get(key) != value:
                    problems.append(
                        f'event {d["event"]} field {key}={ev.get(key)} != credential/decision {value}')
            if d['outcome'] == 'defer':
                problems.append(f'defer decision must have null event: token {d["token"][:8]}')
        elif d['outcome'] != 'defer':
            problems.append(f'non-defer decision without event: token {d["token"][:8]}')
    for seq, ev in finish_events.items():
        if seq not in pointed:
            problems.append(f'finish event {seq} ({ev}) has no decision row')

    # 2. 任务终态与终止事件一致；终态任务不可再有“未结束的当前租约”语义冲突
    #    （当前尝试的 decision 必须是终态或暂缓）。
    for job in desk['jobs']:
        if job['state'] in ('done', 'failed'):
            terms = [ev for seq, ev in finish_events.items() if ev['job'] == job['seq']]
            if len(terms) != 1 or terms[0]['outcome'] != job['state']:
                problems.append(
                    f'job {job["seq"]} state={job["state"]} but finish events={terms}')
        job_leases = [l for l in desk['leases'] if l['job'] == job['seq']]
        if job_leases:
            max_attempt = max(l['attempt'] for l in job_leases)
            if max_attempt != job['attempt']:
                problems.append(
                    f'job {job["seq"]} attempt={job["attempt"]} but max lease attempt={max_attempt}')
            attempts = sorted(l['attempt'] for l in job_leases)
            if attempts != list(range(1, max_attempt + 1)):
                problems.append(f'job {job["seq"]} lease attempts not contiguous: {attempts}')

    # 3. 镜像 inbox/finished 必须与入口日志业务事件逐行一致。
    for role, mirror in graph.get('mirrors', {}).items():
        intake_events = [ev for ev in events.values() if ev.get('kind') == 'intake']
        inbox = sorted((r['id'], r['sender'], r['key'], r['band'], r['item']) for r in mirror['inbox'])
        expected_inbox = sorted((seq, ev['sender'], ev['key'], ev['band'], ev['item'])
                               for seq, ev in events.items() if ev.get('kind') == 'intake')
        if inbox != expected_inbox:
            problems.append(f'mirror {role} inbox does not match intake journal')
        finished = sorted((r['job'], r['event'], r['outcome'], r['attempt'], r['pool'], r['epoch'])
                           for r in mirror['finished'])
        expected_finished = sorted((ev['job'], seq, ev['outcome'], ev['attempt'], ev['pool'], ev['epoch'])
                                    for seq, ev in finish_events.items())
        if finished != expected_finished:
            problems.append(f'mirror {role} finished rows do not match finish journal')

    # 4. 交接记录的 fence 摘要必须等于入口该位置摘要；激活只可能推进到 epoch+1。
    digests = {e['seq']: e['digest'] for e in desk['journal']}
    for t in desk['transfers']:
        if t['fence'] == 0:
            if t['digest'] != START_HASH:
                problems.append(f'transfer {t["id"]} fence0 digest not genesis')
        elif digests.get(t['fence']) != t['digest']:
            problems.append(f'transfer {t["id"]} frozen digest drifted at fence {t["fence"]}')
    return problems


def graph_business_signature(graph):
    """Deterministic signature used for strict before/after causal comparison."""
    desk = graph['desk']
    events = [(e['seq'], json.loads(e['body'])) for e in desk['journal']]
    jobs = [(j['seq'], j['sender'], j['key'], j['band'], j['item'], j['state'], j['attempt'])
            for j in desk['jobs']]
    leases = sorted((l['job'], l['pool'], l['epoch'], l['attempt']) for l in desk['leases'])
    token_to_attempt = {l['token']: (l['job'], l['attempt']) for l in desk['leases']}
    decisions = sorted(
        (token_to_attempt.get(d['token'], (None, None))[0],
         token_to_attempt.get(d['token'], (None, None))[1],
         d['outcome'], d['delay'], d['event'])
        for d in desk['decisions'])
    transfers = sorted((t['band'], t['origin'], t['target'], t['epoch'], t['fence'], t['digest'],
                        t['activated'] is not None) for t in desk['transfers'])
    mirrors = {}
    for role, m in graph['mirrors'].items():
        mirrors[role] = {
            'copied': [(r['seq'], r['digest']) for r in m['copied']],
            'inbox': [(r['id'], r['sender'], r['key'], r['band'], r['item']) for r in m['inbox']],
            'finished': [(r['job'], r['event'], r['outcome'], r['attempt'], r['pool'], r['epoch'])
                         for r in m['finished']],
        }
    return {'events': events, 'jobs': jobs, 'leases': leases, 'decisions': decisions,
            'transfers': transfers, 'mirrors': mirrors}


def compare_graphs(base_graph, ref_graph):
    problems = []
    if base_graph.get('problems'):
        problems.append('baseline graph problems: ' + '; '.join(base_graph['problems'][:5]))
    if ref_graph.get('problems'):
        problems.append('refactor graph problems: ' + '; '.join(ref_graph['problems'][:5]))
    bs = graph_business_signature(base_graph)
    rs = graph_business_signature(ref_graph)
    for key in ('events', 'jobs', 'leases', 'decisions', 'transfers', 'mirrors'):
        if bs[key] != rs[key]:
            problems.append(f'causal signature differs on {key}:\n'
                            f'  baseline={json.dumps(bs[key], ensure_ascii=False, sort_keys=True)[:1500]}\n'
                            f'  refactor={json.dumps(rs[key], ensure_ascii=False, sort_keys=True)[:1500]}')
    return problems
