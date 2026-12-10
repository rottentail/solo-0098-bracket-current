import argparse
import json
import uuid

from .concurrent import exercise
from .normal import lifecycle, old_ticket
from .renewal import renewal_workflow

ACTIONS = {
    'lifecycle': lifecycle,
    'crossing': old_ticket,
    'concurrent': lambda run: exercise(run, 32, .023),
    'renewal': lambda run: renewal_workflow(run),
}


def main():
    parser = argparse.ArgumentParser(description='汐签真实流量演练')
    parser.add_argument('--workflow', choices=(*ACTIONS, 'renew', 'all'), default='all')
    args = parser.parse_args()
    if args.workflow == 'all':
        selected = ACTIONS
    elif args.workflow == 'renew':
        selected = {'renewal': ACTIONS['renewal']}
    else:
        selected = {args.workflow: ACTIONS[args.workflow]}
    for name, operation in selected.items():
        result = operation('drill-' + uuid.uuid4().hex[:12])
        print(json.dumps({'workflow':name,'result':result}, ensure_ascii=False))


if __name__ == '__main__':
    main()
