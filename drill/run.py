import argparse
import json
import uuid

from .concurrent import exercise
from .groups import contention, normal
from .normal import lifecycle, old_ticket

ACTIONS = {
    'lifecycle': lifecycle,
    'crossing': old_ticket,
    'concurrent': lambda run: exercise(run, 32, .023),
    'group-normal': lambda run: normal(run, 128),
    'group-contention': lambda run: contention(run, 128),
}


def main():
    parser = argparse.ArgumentParser(description='汐签真实流量演练')
    parser.add_argument('--workflow', choices=(*ACTIONS, 'all'), default='all')
    args = parser.parse_args()
    selected = ACTIONS if args.workflow == 'all' else {args.workflow:ACTIONS[args.workflow]}
    for name, operation in selected.items():
        result = operation('drill-' + uuid.uuid4().hex[:12])
        print(json.dumps({'workflow':name,'result':result}, ensure_ascii=False))


if __name__ == '__main__':
    main()
