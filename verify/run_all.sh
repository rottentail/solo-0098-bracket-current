#!/usr/bin/env bash
# 可重跑的完整核对：规则矩阵 -> 29 组前后对照 -> 四路演练 -> 存量兼容。
# 不依赖 Docker；使用本机 Python 3 与回环端口，运行库放在 /tmp/bracket-qa。
set -euo pipefail
cd "$(dirname "$0")/.."
export BRACKET_QA_HOME="${BRACKET_QA_HOME:-/tmp/bracket-qa}"
mkdir -p verify/reports "$BRACKET_QA_HOME"
echo "== [1/4] 统一裁决规则表 + SQL 真值矩阵 =="
python3 -I verify/qa.py rules
echo "== [2/4] 重构前后 30 组对照（基线 4925b1a 快照 vs 当前重构树） =="
python3 -I verify/qa.py compare "$@"
echo "== [3/4] 四路持续登记演练（首发 P95 <= 250ms） =="
python3 -I verify/qa.py drill
echo "== [4/4] 存量请求与原凭据兼容演练 =="
python3 -I verify/qa.py compat
echo "ALL CHECKS PASSED. Reports in verify/reports/"
