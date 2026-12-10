# r007 生命周期统一裁决 · 可重跑核对套件

本目录把「领取资格 / 既有回执重投 / 旧尝试超期 / 重领」四类规则收拢到唯一业务裁决
`current/lifecycle.py`，并提供不依赖 Docker、可反复重跑的前后对照、四路演练与存量
兼容核对。所有运行期 SQLite 与日志放在 `$BRACKET_QA_HOME`（默认 `/tmp/bracket-qa`），
报告写入 `verify/reports/`。

## 一处裁决，三个入口共用

`current/lifecycle.py` 是纯规则模块（不导入 HTTP/持久层），时间一律以显式毫秒
`now` 传入，事实一律来自调用方在同一个 `BEGIN IMMEDIATE` 写事务内已经读到的
`job / current_lease / decision`：

| 裁决 | 函数 | 细粒度原因 | 对外 HTTP 口径（与重构前一致） |
| --- | --- | --- | --- |
| 领取资格 | `claim_verdict(job, current_lease, now)` | `ready_due` / `deferred_pending` / `lease_live` / `lease_expired` / `terminal` | 详情 `claimable`、`lease_live`；领取候选 SQL 谓词 `CLAIMABLE_SQL` |
| 回执重投 | `settle_verdict(..., decision=...)` | `replay_same` / `replay_conflict` | 同处置 200 `replay:true` 原回执；不同处置 409 `outcome_conflict` |
| 旧尝试超期 | 同上（无 decision 分支） | `reject_expired`（`now>=deadline`）/ `reject_superseded`（尝试号落后）/ `reject_closed`（任务已终态）/ `reject_requeued` | 统一 409 `lease_elapsed` |
| 重领 | 领取候选命中 `lease_expired` 后 `lease_store.issue` | 签发 `job.attempt+1` 新凭据 | 新 token、新尝试号；旧凭据不再能覆盖 |

边界口径与基线逐字一致：租约 `now < deadline` 有效，`now == deadline` 即失效；
`ready_at <= now` 即可领取。`POST /api/claim`（`current/issuing.py`）使用
`lifecycle.CLAIM_CANDIDATE_SQL` 选候选并在事务内再跑一次 `claim_verdict` 闸门；
`POST /api/settle`（`current/disposition.py`）完全按 `settle_verdict` 的裁决提交或
拒绝；`GET /api/job/{id}`（`current/observatory.py`）用同一个 `claim_verdict`
计算 `lease_live/claimable/claim_reason`。事件的线路/代次/尝试号由
`lifecycle.finish_event(lease, outcome)` 从被裁决凭据同源生成。

竞争正确性没有靠内存锁：所有状态变化仍在 SQLite `BEGIN IMMEDIATE` 写事务内，
裁决所用事实在加锁后读取，提交与状态变化（重领、交接激活、并发重投）由写锁
串行化；对照套件中的 G24/G25/G26/G31 以真实并发验证。

## 一键运行

```sh
bash verify/run_all.sh                 # rules + 30 组对照 + 四路演练 + 兼容
# 或分步：
python3 verify/qa.py rules             # 25 条规则断言 + 6000 世界 SQL/Python 真值矩阵
python3 verify/qa.py compare           # 30 组重构前后对照（双栈真实 HTTP）
python3 verify/qa.py compare --groups G12,G22,G31
python3 verify/qa.py drill             # 四路持续登记演练，P95 闸门 250ms
python3 verify/qa.py compat             # 基线数据/原凭据 -> 重构升级可读可用
```

仅需 Python 3.11+ 标准库（本仓库运行镜像为 3.12）；脚本会用
`git archive 4925b1a` 导出 pristine 基线到 `verify/snapshots-baseline/`
（可用 `.baseline-rev` 标记复用；该目录已加入 `.gitignore`，可随时删除重建）。
无 Docker 守护进程时，`verify/lab/stack.py` 会为每套被测代码启动三个真实角色进程
（desk / reed / mist，各自独立 SQLite 文件、回环端口、真实 HTTP 复制），拓扑与
`compose.yaml` 相同，只是把容器网络换成本机回环。

Docker/Compose 路径不变，且新增了四路演练工作流：

```sh
docker compose build desk && docker compose up -d --wait
docker compose run --rm --no-deps load python -m drill.run --workflow fourway
```

## 30 组对照（要求 ≥24，实际 30 个 HTTP 组 + 规则矩阵）

每组在**同一组脚本**下分别驱动基线栈与重构栈，记录逐步 HTTP 状态/错误码与规范化
可观察量（token、随机交接号、摘要、时间戳全部脱敏归一），并在停栈前后直接读取
三个 SQLite 卷核对事件因果图（哈希链、decision↔finish 事件身份、镜像 inbox/
finished 与入口日志逐行一致、交接冻结摘要）。

| 组 | 覆盖的业务口径 |
| --- | --- |
| G01–G05 | 首次登记、同键重投原接收号、内容冲突保留原任务、输入/报文校验、空门与租约参数边界 |
| G06–G09 | 领取发放形状（尝试号/线路/代次/40 位凭据/截止时刻）、详情持有判定、done/failed 终态不重发、未知凭据与处置校验 |
| G10–G11 | 已登记后**相同处置**重投取原事件；**不同处置** 409 且不改写原结果 |
| G12 | **截止前**成功；短租约**截止后**旧凭据 409；重领第二次尝试；第二次登记后旧凭据再提交仍 409；同稿/冲突重投；尝试历史 |
| G14–G15 | **暂缓到点**前不可领（详情 `deferred_pending`）、到点以 attempt 2 重领并完成；暂缓同 delay 重投、不同 delay/不同 outcome 冲突 |
| G16 | 旧尝试超期链、**第二次尝试已发放**后旧提交被拒、两次尝试历史 |
| G17–G21 | 交接冻结前缀/代次；候选**不可达** `candidate_unverified` 后同一申请恢复确认；候选落后追平；并行申请 `stale_transfer`；反向移交用新代次 |
| G22–G23 | **旧线切换后提交**：14s 旧凭据在 reed/1 切换到 mist/2 后仍成功确认且事件记旧线旧代次，同稿重投/冲突；新线发放记 mist/2；两条带彼此独立 |
| G24 | 同凭据 8 线程并发登记：恰好 1 次首发、7 次重放、唯一 finish 事件 |
| G25 | 12 线程并发领取同一任务：恰好 1 个有效凭据（attempt 1），其余 null |
| G26 | 截止点提交 vs 重领的不定分支竞争：两侧各自满足同一组安全不变量（无 5xx、单决策/单事件或唯一重领） |
| G31 | 确定过截止后 3 个旧提交并发全 409、4 个并发领取恰好签发 attempt 2；两侧轨迹与因果图严格一致 |
| G27–G30 | 三路生命周期事件位置因果与双边 matched、日志分页边界、详情完整尝试历史、健康检查与工作台静态资源 |

模式说明：`trace` 组要求逐步轨迹与因果签名两侧**严格一致**；`invariants` 组
（G24/G25/G31）额外要求并发汇总计数一致；`safety` 组（G26）允许竞争分支不同，
但两侧都必须通过同一组安全不变量与持久层因果校验。

报告：

- `verify/reports/comparison-report.md` / `.json`：30 组逐条 PASS/FAIL、断言数、
  耗时、两侧摘要与失败明细；
- `verify/reports/fourway-report.md` / `.json`：四路演练的 P95/P50/MAX、四路
  96 首发与重投、消费池分布、四个跨线检查点的完整因果证据；
- `verify/reports/compat-report.md` / `.json`：22 项存量兼容检查。

## 四路持续登记演练的口径

`drill/fourway.py`（同时注册为 `drill.run --workflow fourway`）：4 个写线程各
连续登记 24 个新键（共 96 首发，每个立即同键重投校验），2 个处理线程持续领取
`done`，另有编排线程把跨线案例织入同一负载：silt 切换期间持有的 14s 旧锚点
在切换后按 reed/1 确认；shoal 跑正向切换+竞争申请+新线发放+旧线提交/重投/冲突+
反向移交；shelf 跑截止/重领与暂缓到点。P95 统计四路首发 HTTP 延迟
（与既有 `drill/concurrent.py` 同一计时口径），闸门 `--p95-limit 250`（ms）。

## 存量兼容

`qa compat` 先用**基线代码**播种：未过期旧线长凭据、已登记 done 回执、超期+第二次
凭据链、已激活的 shoal 跨线；停止基线并 `wal_checkpoint(TRUNCATE)` 后复制三个
SQLite 卷，再由**重构代码**打开同一份数据，验证旧请求/旧凭据可读可用、回执重投
与冲突口径不变、新请求在旧哈希链之后连续、两卷链完整。生产代码未改 schema，
仅新增 `current/lifecycle.py` 一个模块。
