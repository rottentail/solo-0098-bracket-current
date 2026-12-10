#!/usr/bin/env python3
"""汐签 r007 生命周期收拢 · 可重跑核对入口（无需 Docker）。

子命令：
  rules    纯规则表 + SQL/Python 真值矩阵（秒级，不启动服务）
  compare  29 组重构前后对照（每组双栈真实 HTTP + 因果图，约数分钟）
  drill    四路持续登记演练（含跨线检查点，首发 P95 <= 250ms）
  compat   基线数据/原凭据 -> 重构代码升级可读可用演练
  all      依次执行 rules -> compare -> drill -> compat

常用：
  python3 verify/qa.py rules
  python3 verify/qa.py compare --only G01,G12,G22,G24,G26
  python3 verify/qa.py drill
  python3 verify/qa.py compat
报告写入 verify/reports/；运行期 SQLite 放在 $BRACKET_QA_HOME（默认 /tmp/bracket-qa）。
"""
import argparse
import sys
from pathlib import Path

VERIFY_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(VERIFY_DIR))
sys.path.insert(0, str(VERIFY_DIR.parent))


def cmd_rules(_args):
    from lab.rule_cases import run
    return run()


def cmd_compare(args):
    from lab.compare import run_all
    only = [item.strip() for item in args.groups.split(',') if item.strip()] if args.groups else None
    return run_all(only=only)


def cmd_drill(args):
    from lab.drill_run import run_drill
    return run_drill(writers=args.writers, per_writer=args.per_writer, p95_limit=args.p95_limit)


def cmd_compat(_args):
    from lab.compat import run_compat
    return run_compat()


def cmd_all(args):
    rc = cmd_rules(args)
    if rc:
        return rc
    rc = cmd_compare(args)
    if rc:
        return rc
    rc = cmd_drill(args)
    if rc:
        return rc
    return cmd_compat(args)


def main():
    parser = argparse.ArgumentParser(description='汐签生命周期统一裁决核对套件')
    sub = parser.add_subparsers(dest='command', required=True)

    sub.add_parser('rules', help='规则表与 SQL 真值矩阵')

    p_compare = sub.add_parser('compare', help='重构前后 ≥24 组对照')
    p_compare.add_argument('--groups', default='', help='只跑指定组，逗号分隔，如 G01,G12')

    p_drill = sub.add_parser('drill', help='四路持续登记演练 + P95')
    p_drill.add_argument('--writers', type=int, default=4)
    p_drill.add_argument('--per-writer', type=int, default=24)
    p_drill.add_argument('--p95-limit', type=float, default=250.0)

    sub.add_parser('compat', help='存量请求与原凭据兼容演练')
    sub.add_parser('all', help='rules + compare + drill + compat')

    args = parser.parse_args()
    handlers = {'rules': cmd_rules, 'compare': cmd_compare, 'drill': cmd_drill,
                'compat': cmd_compat, 'all': cmd_all}
    return handlers[args.command](args)


if __name__ == '__main__':
    raise SystemExit(main())
