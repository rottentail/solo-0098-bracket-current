# 重构前后生命周期对照报告

- 运行编号：`20261210-030542-cf6107`
- 基线版本：`4925b1a`（pristine `verify/snapshots-baseline`）
- 重构树：`/workspace/current`（统一裁决 `current/lifecycle.py`）
- 组数：30（要求 ≥24）；通过 **30** / 失败 0
- 口径：每组在两套真实 loopback 三服务栈上执行同一脚本，比对 HTTP 状态/错误码、可领取性、事件因果图与直接 SQLite 不变量。

| 组 | 场景 | 覆盖口径 | 模式 | 结果 | 断言(基/重) | 耗时s |
| --- | --- | --- | --- | --- | --- | --- |
| G01 | 首次登记与详情可领取判定 | intake-first;detail-claimable | trace | ✅ PASS | 7/7 / 7/7 | 0.9 |
| G02 | 相同接收键重投返回原接收号 | intake-repeat | trace | ✅ PASS | 4/4 / 4/4 | 0.9 |
| G03 | 同键不同内容冲突且保留原任务 | intake-conflict | trace | ✅ PASS | 6/6 / 6/6 | 0.9 |
| G04 | 登记输入与报文校验 | validation | trace | ✅ PASS | 7/7 / 7/7 | 0.1 |
| G05 | 空门与领取参数边界 | claim-empty;validation | trace | ✅ PASS | 10/10 / 10/10 | 0.1 |
| G06 | 领取发放形状与详情持有判定 | claim-issue;lease-live | trace | ✅ PASS | 9/9 / 9/9 | 0.9 |
| G07 | done 登记与终态详情 | settle-done;event-causality | trace | ✅ PASS | 7/7 / 7/7 | 1.4 |
| G08 | failed 终止后不再发放 | settle-failed;closed | trace | ✅ PASS | 5/5 / 5/5 | 1.4 |
| G09 | 未知凭据与处置参数校验 | unknown-lease;validation | trace | ✅ PASS | 8/8 / 8/8 | 0.1 |
| G10 | 已登记后相同处置重投取原回执 | result-repeat-same | trace | ✅ PASS | 5/5 / 5/5 | 1.4 |
| G11 | 已登记后不同处置重投冲突 | result-repeat-conflict | trace | ✅ PASS | 6/6 / 6/6 | 1.4 |
| G12 | 截止前后、超期拒绝、重领与第二次尝试 | deadline-before-after;reclaim;second-attempt | trace | ✅ PASS | 22/22 / 22/22 | 1.9 |
| G14 | 暂缓窗口内不可领、到点后重领 | defer-pending;defer-due | trace | ✅ PASS | 14/14 / 14/14 | 1.4 |
| G15 | 暂缓回执相同重投/不同延迟冲突 | defer-repeat;defer-conflict | trace | ✅ PASS | 11/11 / 11/11 | 0.9 |
| G16 | 旧尝试超期链与第二次尝试已发放 | expired;second-attempt-issued | trace | ✅ PASS | 14/14 / 14/14 | 1.3 |
| G17 | 交接申请冻结前缀与代次 | crossing-freeze | trace | ✅ PASS | 6/6 / 6/6 | 0.1 |
| G18 | 候选不可达返回未核对、恢复后同一申请确认 | candidate-offline;retry-same-application;switch | trace | ✅ PASS | 10/10 / 10/10 | 0.9 |
| G19 | 候选落后追平后确认同一申请 | candidate-behind;catch-up | trace | ✅ PASS | 7/7 / 7/7 | 0.8 |
| G20 | 并行交接申请的代次竞争 | stale-transfer | trace | ✅ PASS | 10/10 / 10/10 | 0.1 |
| G21 | 反向移交使用新代次证明 | reverse-crossing | trace | ✅ PASS | 10/10 / 10/10 | 0.2 |
| G22 | 旧线切换后旧凭据提交与回执重投 | old-line-after-switch;old-confirm;repeat | trace | ✅ PASS | 22/22 / 22/22 | 1.9 |
| G23 | 两条带切换彼此独立且旧线可确认 | multi-band;cross-line | trace | ✅ PASS | 16/16 / 16/16 | 1.8 |
| G24 | 同凭据八线程并发登记只生效一次 | race-same-token;idempotency | invariants | ✅ PASS | 6/6 / 6/6 | 1.4 |
| G25 | 十二线程并发领取同一任务只发一个凭据 | race-claim;issued | invariants | ✅ PASS | 4/4 / 4/4 | 0.9 |
| G26 | 截止点提交与重领竞争的安全不变量（分支不定） | mixed-race;time-boundary;safety | safety | ✅ PASS | 10/10 / 10/10 | 1.8 |
| G31 | 过截止后并发提交/重领：旧提交全拒且只发一次新尝试 | post-deadline-race;reclaim | invariants | ✅ PASS | 10/10 / 10/10 | 1.7 |
| G27 | 持续生命周期下的事件因果与双边一致 | causality;mirror;defer-redrive | trace | ✅ PASS | 13/13 / 13/13 | 1.3 |
| G28 | 日志分页与页长约束 | journal-pagination | trace | ✅ PASS | 10/10 / 10/10 | 0.8 |
| G29 | 详情完整尝试历史 | detail-history | trace | ✅ PASS | 9/9 / 9/9 | 1.3 |
| G30 | 健康检查与工作台静态资源 | health;web-assets | trace | ✅ PASS | 4/4 / 4/4 | 0.1 |
