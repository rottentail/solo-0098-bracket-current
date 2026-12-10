"""Run the independent acceptance and write a reproducible report.

Usage:
    python -m audit.run --desk http://127.0.0.1:18098 \
        --pool-reed http://127.0.0.1:18099 --pool-mist http://127.0.0.1:18100 \
        --history history.json --report report.json

The written history is verified twice: once from the in-memory record and once
re-read from disk. Both verdicts and the history digest must agree, which is the
same-history-same-verdict claim made by the report itself.
"""
import argparse
import json
import os
import time

from . import contrast
from .record import run_drill
from .verify import history_digest, verify_history


CONTRASTS = (
    ('legal_old_line', contrast.legal_old_line, 'pass'),
    ('misattributed_old_attempt', contrast.misattributed, 'fail'),
    ('mislabelled_new_line', contrast.mislabelled_old_line, 'fail'),
    ('insufficient_evidence', contrast.insufficient_evidence, 'undecided'),
)


def _report_digest(report):
    import hashlib
    return hashlib.sha256(json.dumps(report, ensure_ascii=False,
                                     sort_keys=True).encode()).hexdigest()


def build_contrasts(history):
    rows = []
    for name, transform, expected in CONTRASTS:
        try:
            derived = transform(history)
            report = verify_history(derived)
        except (ValueError, KeyError) as error:
            rows.append({'control': name, 'status': 'undecided',
                         'expected': expected, 'reason': f'样本不适用: {error}'})
            continue
        rows.append({'control': name, 'status': 'pass' if report['verdict'] == expected else 'fail',
                     'expected': expected, 'observed': report['verdict'],
                     'failed': report['statuses']['fail'],
                     'undecided': report['statuses']['undecided'][:6],
                     'history_digest': report['history_digest']})
    return rows


def main():
    parser = argparse.ArgumentParser(description='汐签独立并发历史验收')
    parser.add_argument('--desk', default=os.environ.get('DESK_URL', 'http://desk:8080'))
    parser.add_argument('--pool-reed', default=os.environ.get('POOL_URL_REED', 'http://reed:8080'))
    parser.add_argument('--pool-mist', default=os.environ.get('POOL_URL_MIST', 'http://mist:8080'))
    parser.add_argument('--tag', default=None)
    parser.add_argument('--history', default=None, help='写入原始观测历史')
    parser.add_argument('--report', default=None, help='写入裁决报告')
    args = parser.parse_args()

    tag = args.tag or ('accept-' + str(time.time_ns() // 1_000_000))
    history = run_drill(args.desk, {'reed': args.pool_reed, 'mist': args.pool_mist}, tag)
    history['timing']['report_ready_ms'] = time.time_ns() // 1_000_000
    core = verify_history(history)
    history['recorded_replay'] = True
    history['replay'] = {'history_digest': history_digest(history),
                         'verdict': core['independent_verdict']}
    first = verify_history(history)
    first['contrasts'] = build_contrasts(history)
    first['timing'] = history['timing']
    first['request_samples'] = {'total': len(history['requests']),
                                'intakes_in_journal': first['journal']['counts']['intake'],
                                'finishes_in_journal': first['journal']['counts']['finish'],
                                'coverage': history.get('coverage')}

    if args.history:
        with open(args.history, 'w', encoding='utf-8') as stream:
            json.dump(history, stream, ensure_ascii=False, sort_keys=True, indent=1)
        with open(args.history, encoding='utf-8') as stream:
            recorded = json.load(stream)
        second = verify_history(recorded)
        same = (second['verdict'] == first['verdict']
                and second['history_digest'] == first['history_digest'])
        first = dict(first, disk_replay={'same': same,
                                         'verdict': second['verdict'],
                                         'digest': second['history_digest'],
                                         'report_digest': _report_digest(second),
                                         'contrasts': build_contrasts(recorded)})
    if args.report:
        with open(args.report, 'w', encoding='utf-8') as stream:
            json.dump(first, stream, ensure_ascii=False, sort_keys=True, indent=1)
    spent = time.time_ns() // 1_000_000 - history['timing']['stress_started_ms']
    print(json.dumps({'verdict': first['verdict'],
                      'statuses': {'fail': first['statuses']['fail'],
                                   'undecided': first['statuses']['undecided']},
                      'journal': first['journal'],
                      'history_digest': first['history_digest'],
                      'contrasts': first['contrasts'],
                      'elapsed_ms': spent,
                      'disk_replay': first.get('disk_replay')}, ensure_ascii=False))
    if spent > 45_000:
        raise SystemExit('整组验收超出 45 秒预算')
    if first['verdict'] != 'pass':
        raise SystemExit(1)


if __name__ == '__main__':
    main()
