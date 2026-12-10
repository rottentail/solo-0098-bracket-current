"""Trace recording, normalization and before/after comparison primitives."""
import copy
import json
import re

HEX40 = re.compile(r'\b[0-9a-f]{40}\b')
HEX24 = re.compile(r'\b[0-9a-f]{24}\b')
HEX64 = re.compile(r'\b[0-9a-f]{64}\b')
HEX16 = re.compile(r'\b[0-9a-f]{16}\b')
# Server millisecond timestamps live in this range (2001..2286).  Business
# sequence numbers are small and must survive normalization.
MS_RANGE = (1_000_000_000_000, 9_999_999_999_999)


def redact(value, maps=None):
    """Remove random credentials/ids/digests/timestamps so traces compare."""
    if maps is None:
        maps = {'token': {}, 'transfer': {}, 'digest': {}, 'volume': {}}
    if isinstance(value, dict):
        out = {}
        for key, item in value.items():
            if key in ('token',) and isinstance(item, str):
                out[key] = maps['token'].setdefault(item, f'<token:{len(maps["token"])}>')
            elif key in ('id',) and isinstance(item, str) and HEX24.fullmatch(item):
                out[key] = maps['transfer'].setdefault(item, f'<transfer:{len(maps["transfer"])}>')
            elif key in ('digest',) and isinstance(item, str):
                out[key] = '<digest>'
            elif key in ('volume',) and isinstance(item, str):
                out[key] = maps['volume'].setdefault(item, f'<volume:{len(maps["volume"])}>')
            elif key in ('committed', 'issued', 'deadline', 'opened', 'activated') and isinstance(item, int):
                out[key] = '<ms>'
            else:
                out[key] = redact(item, maps)
        return out
    if isinstance(value, list):
        return [redact(item, maps) for item in value]
    if isinstance(value, str):
        text = HEX64.sub('<digest>', value)
        text = HEX40.sub(lambda m: maps['token'].setdefault(m.group(0), f'<token:{len(maps["token"])}>'), text)
        text = HEX24.sub(lambda m: maps['transfer'].setdefault(m.group(0), f'<transfer:{len(maps["transfer"])}>'), text)
        text = HEX16.sub('<volume>', text)
        return text
    if isinstance(value, int) and MS_RANGE[0] <= value <= MS_RANGE[1]:
        return '<ms>'
    return value


class Recorder:
    def __init__(self, side, group):
        self.side = side
        self.group = group
        self.steps = []
        self.checks = []
        self.summary = {}

    def check(self, condition, name, detail=''):
        self.checks.append({'name': name, 'ok': bool(condition), 'detail': str(detail)})
        return bool(condition)

    def add_step(self, name, result, request=None, obs=None, volatile=False):
        rec = {
            'name': name,
            'volatile': volatile,
            'method': (request or {}).get('method', 'POST'),
            'path': redact((request or {}).get('path')) if (request or {}).get('path') else None,
            'body': redact((request or {}).get('body')) if (request or {}).get('body') is not None else None,
            'status': result.status,
            'code': result.code(),
            'obs': redact(obs) if obs is not None else redact(result.payload),
        }
        self.steps.append(rec)
        return rec

    def set_summary(self, key, value):
        self.summary[key] = redact(value)

    def pass_count(self):
        return sum(1 for c in self.checks if c['ok'])

    def fail_count(self):
        return sum(1 for c in self.checks if not c['ok'])


def canonical_step(step):
    """Project a recorded step onto the fields the comparison cares about."""
    return {
        'name': step['name'],
        'method': step['method'],
        'path': step['path'],
        'body': step['body'],
        'status': step['status'],
        'code': step['code'],
        'obs': step['obs'],
    }


def diff_traces(base_rec, ref_rec):
    """Compare two side traces step-by-step. Returns list of mismatch strings."""
    problems = []
    b, r = base_rec.steps, ref_rec.steps
    if len(b) != len(r):
        problems.append(f'step count differs: baseline {len(b)} vs refactor {len(r)}')
    for i, (bs, rs) in enumerate(zip(b, r)):
        if bs.get('volatile') or rs.get('volatile'):
            continue
        bc, rc = canonical_step(bs), canonical_step(rs)
        if bc['name'] != rc['name']:
            problems.append(f'step[{i}] name differs: {bc["name"]} vs {rc["name"]}')
        for key in ('method', 'path', 'body', 'status', 'code'):
            if bc[key] != rc[key]:
                problems.append(
                    f'step[{i}] {bc["name"]} {key} differs: baseline={json.dumps(bc[key], ensure_ascii=False)[:300]} '
                    f'refactor={json.dumps(rc[key], ensure_ascii=False)[:300]}')
        if bc['obs'] != rc['obs']:
            problems.append(
                f'step[{i}] {bc["name"]} observable differs:\n  baseline={json.dumps(bc["obs"], ensure_ascii=False, sort_keys=True)[:800]}\n'
                f'  refactor={json.dumps(rc["obs"], ensure_ascii=False, sort_keys=True)[:800]}')
    return problems


def compare_summaries(base_rec, ref_rec):
    problems = []
    if base_rec.summary != ref_rec.summary:
        problems.append('race/invariant summary differs:')
        problems.append('  baseline=' + json.dumps(base_rec.summary, ensure_ascii=False, sort_keys=True)[:1200])
        problems.append('  refactor=' + json.dumps(ref_rec.summary, ensure_ascii=False, sort_keys=True)[:1200])
    return problems
