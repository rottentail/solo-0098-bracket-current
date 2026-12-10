"""Command line entry for the rolling replacement.

    python -m rollout.entry --request request.json
    cat request.json | python -m rollout.entry
    docker compose exec -T desk python -m rollout.entry --request /volume/request.json

Exit codes: 0 rollout complete, 1 interrupted (health failure or invariant
breach; state is consistent and the same request can be rerun), 2 the request
itself was invalid, 3 the runtime was unavailable.
"""
import argparse
import json
import sys
from pathlib import Path

from .checkpoint import Checkpoint
from .desk import Desk
from .engine import Engine, RolloutFault
from .plan import Plan, load
from .runtime import Compose, Local, RuntimeFault
from .simulate import Simulator


def parse_arguments():
    parser = argparse.ArgumentParser(description='双边领取容器滚动换版')
    parser.add_argument('--request', help='JSON 请求文件；省略时从标准输入读取')
    parser.add_argument('--state', default='rollout-state.json', help='断点文件路径')
    parser.add_argument('--runtime', choices=('compose', 'local'), default='compose')
    parser.add_argument('--project', default='bracket-current', help='Compose 项目名')
    parser.add_argument('--desk', default=None, help='入口地址；默认按运行后端推断')
    parser.add_argument('--local-root', default='/tmp/bracket-rollout',
                        help='local 后端的进程与卷目录')
    parser.add_argument('--health-seconds', type=int, default=60)
    parser.add_argument('--break-on', action='append', metavar='POOL=VERSION',
                        help='演练用：让该池第一次以该版本启动时健康检查失败（local 后端）')
    parser.add_argument('--down', action='store_true', help='停止 local 后端并清理进程表')
    parser.add_argument('--dry-run', action='store_true', help='只打印将执行的步骤')
    return parser.parse_args()


def read_request(path):
    if path:
        with open(path) as stream:
            text = stream.read()
    else:
        text = sys.stdin.read()
    if not text.strip():
        raise Plan('没有收到换版请求')
    return load(text)


def build_runtime(arguments, plan):
    if arguments.runtime == 'compose':
        return Compose(arguments.project)
    simulator = None
    if arguments.break_on:
        simulator = Simulator(str(Path(arguments.local_root) / 'faults.json'),
                              Simulator.parse_rules(arguments.break_on)).load()
    versions = {'reed':plan['reed_version'], 'mist':plan['mist_version']}
    return Local(arguments.local_root, versions, simulator=simulator)


def main():
    arguments = parse_arguments()
    try:
        plan = read_request(arguments.request)
    except Plan as fault:
        print(json.dumps({'ok':False, 'code':fault.code, 'message':fault.message,
                          'stage':'request'}, ensure_ascii=False), file=sys.stderr)
        return 2
    runtime = build_runtime(arguments, plan)
    if arguments.down:
        if getattr(runtime, 'down', None) is None:
            print(json.dumps({'ok':False, 'message':'只有 local 后端支持 --down'},
                             ensure_ascii=False), file=sys.stderr)
            return 2
        runtime.down()
        print(json.dumps({'ok':True, 'down':True}, ensure_ascii=False))
        return 0
    if arguments.dry_run:
        print(json.dumps({'ok':True, 'dry_run':True, 'plan':plan, 'runtime':runtime.name,
                          'steps':[
                              '读取两侧当前版本与各条带线路',
                              '每一侧：把该侧全部条带换到对侧并证明对侧能发放',
                              '该侧：先取一张旧线凭据，再停容器，容器停止期间登记该凭据结果',
                              '该侧：以目标版本启动并等待健康检查，失败则回退到上一好版本',
                              '两侧完成后：按请求恢复条带分布',
                              '核对两侧版本、各条带发放能力与两个卷的前缀']},
                         ensure_ascii=False, indent=1))
        return 0
    try:
        runtime.preflight()
    except RuntimeFault as fault:
        print(json.dumps({'ok':False, 'code':'runtime_unavailable', 'message':str(fault),
                          'stage':'preflight'}, ensure_ascii=False), file=sys.stderr)
        return 3
    checkpoint = Checkpoint(arguments.state).load()
    try:
        desk = Desk(arguments.desk or runtime.origin())
        engine = Engine(runtime, desk, plan, checkpoint=checkpoint,
                        health_seconds=arguments.health_seconds,
                        log=lambda line: print(line, file=sys.stderr, flush=True))
        result = engine.run()
    except RolloutFault as fault:
        print(json.dumps({'ok':False, 'code':fault.code, 'message':fault.message,
                          'detail':fault.report, 'plan':plan}, ensure_ascii=False, default=str))
        return 1
    except RuntimeFault as fault:
        print(json.dumps({'ok':False, 'code':'runtime_failure', 'message':str(fault),
                          'plan':plan}, ensure_ascii=False, default=str))
        return 3
    print(json.dumps({'ok':True, 'result':result}, ensure_ascii=False, default=str))
    return 0


if __name__ == '__main__':
    sys.exit(main())
