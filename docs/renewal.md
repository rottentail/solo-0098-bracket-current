# 凭据续期（Renewal）设计与竞争证明

## 协议

`POST /api/renew`（工作台“续期”表单与处理进程共用）

```json
{
  "token": "领取返回的随机凭据",
  "renew_key": "本次续期操作的客户端键（同一操作重投必须保持不变）",
  "extend_ms": 1000
}
```

- `extend_ms` 是在凭据**当前截止**上追加的毫秒数（正整数，单次 ≤ 24h；业务上限另由倍数规则裁决）。
- 成功响应字段：`op`、`sequence`、`replay`、`previous_deadline`、`deadline`、`extend_ms`、
  `initial_ms`、`cap_factor`、`cap_extend_ms`、`renewed_ms`、`pool`、`epoch`、`attempt`、`now`。
- 兼容别名：操作键接受 `renew_id/op_key/op_id/operation_id/idempotency_key/...`；
  延长量接受 `extension_ms/add_ms/delta_ms/lease_ms/duration_ms/ttl_ms/renew_ms`；
  路径式入口 `POST /api/leases/<token>/renew` 同样可用。未提供操作键时，服务端按
  `(token, extend_ms)` 的规范化摘要派生稳定键，使相同请求的重投收敛为同一操作。

### 明确的错误结果（均为 JSON `{code,message,details?}`）

| HTTP | code | 触发条件 |
| --- | --- | --- |
| 400 | `invalid_label` / `invalid_number` / `invalid_body` | 字段缺失、格式或范围非法 |
| 404 | `unknown_lease` | 凭据不存在 |
| 409 | `renewal_conflict` | 同一 `(token, renew_key)` 重投但内容（`extend_ms`/摘要）不一致；`details` 同时给出首次与本次内容 |
| 409 | `renewal_cap_exceeded` | 累计延长量 + 本次 > `3 × initial_ms`；`details` 给出初始时长、上限、已续量、请求量与剩余量 |
| 409 | `lease_superseded` | 凭据尝试号已不等于任务当前尝试号（新尝试已签发）——迟到续期不能复活旧凭据 |
| 409 | `lease_resolved` | 任务已 `done/failed/defer`，凭据已结束 |
| 409 | `lease_elapsed` | 仍是当前尝试，但 `now >= deadline`（已过截止且尚未被重领取代） |

## 关键不变量

1. **续期不改身份**：只更新 `leases.deadline` 并追加 `renewals` 审计行；`token`、`job`、
   `attempt`、`pool`、`epoch` 全部不变。因此续期后的 `POST /api/settle` 仍按同一次领取
   登记结果，finish 事件携带原签发线路与代次——切换前后均成立。
2. **操作幂等**：`renewals` 以 `PRIMARY KEY (token, op_id)` 去重，`UNIQUE(token, seq)`
   保证每凭据的续期序号连续。同一操作的任意次重放都返回首次登记的 `after_deadline`
   （`replay:true`），不新增行、不再次推移截止。
3. **累计上限**：`Σ renewals.extend_ms ≤ 3 × leases.initial_ms`（`initial_ms` 在领取时
   落库；旧卷启动时由 `deadline - issued` 回填）。恰好等于上限放行，超出 1ms 即拒绝且
   不写入。
4. **竞争线性化**：续期、到期重领（`claim` 的 `ELIGIBLE` 选择 + `lease_store.issue`
   递增尝试号）、处置都在各自的 `BEGIN IMMEDIATE` 写事务内完成，SQLite 同一时刻只允许
   一个写事务；后到事务在拿到写锁后于事务内重读 `jobs/leases/renewals` 并执行裁决。
   因而两个竞争操作按提交次序串行：
   - 续期先合法提交（`now < deadline`）→ 截止被推到未来 → 随后的重领查询
     `l.deadline <= now` 不成立，不会为同一任务签发新尝试；
   - 重领先提交（观测到 `deadline <= now`）→ `jobs.attempt` 递增并插入新凭据 →
     续期事务读到 `lease.attempt != job.attempt`，返回 `lease_superseded` 并回滚，
     旧凭据此后的 settle 仍得到 `lease_elapsed`。
   不存在两个状态同时生效的交错。

## 可复现验证

```sh
# Compose 真实服务流程（任务要求的 12 请求场景 + 竞争）
docker compose build desk
docker compose up -d --wait
docker compose run --rm --no-deps load python -m drill.run --workflow renewal

# 无 Docker 时：本机拉起 desk/reed/mist 三个真实 HTTP+SQLite 服务并运行同一演练
python3 scripts/local_renewal_check.py renewal

# 进程内集成测试（含完整 12 场景、14 轮竞争扫描、12 并发同操作重投、别名契约）
python3 -m unittest tests.test_renewal -v
```

`drill/renewal.py` 的 `renewal_workflow` 自带断言，任何不变量被破坏都会以非零退出码
失败；标准输出的 JSON 即证据。最近一次在本机三服务栈（Python 3.11，SQLite 3.40，
无 Redis、镜像按日志轮询追赶）的结果：

- 42 次续期调用：P50 ≈ 8 ms、**P95 ≈ 24 ms（限值 200 ms）**、max ≈ 41 ms。
- 12 条请求使用 12 个互不相同的 `lease_ms`（4200…7600 与 3900…7300）：
  前 6 条在 `silt` 切换前由 `reed/epoch1` 首发并续期；一次 `reed→mist`
  （epoch 1→2）确认后，后 6 条由 `mist/epoch2` 首发；12 个绝对截止两两不同。
- 切换后 6 条旧线续期全部成功，且响应中的服务端时间都早于各自**原始**截止；
  6 条旧凭据与 6 条新凭据随后分别按原线路/代次完成处置。
- 同一操作顺序重投 3 次：全部 `replay` 且截止相同；同键改内容：`409 renewal_conflict`；
  同一操作 12 并发重发：恰好 1 次首次提交、11 次重放、只有一个新截止、`renewals` 一行。
- 三倍边界：`1000ms` 初次领取，三次 `+1000` 后累计恰为 3000（=3×）放行；
  再 `+1` 返回 `renewal_cap_exceeded`（`remaining_extend_ms=0`）；
  对历史操作的重放仍返回它当时的新截止。
- 确定性竞争次序：
  - 续期先成立 → 紧随的 claim 返回 `lease:null`，任务仍只有 attempt 1 且截止等于续期回执；
  - 到期重领先签发 attempt 2 → 旧 token 续期精确得到
    `409 lease_superseded`（`token_attempt=1,current_attempt=2`），旧 token settle 得到
    `409 lease_elapsed`，旧凭据无任何续期行；新 token 处置成功。
- 14 轮边界偏移并发竞争（偏移 −150…+150 ms 扫描）的确切分类为
  `{"renewal_effective": 6, "reclaim_effective": 8}`，每轮都校验了“只有一个状态生效”
  及清理后任务终态；单元测试另断言两类在扫描中均出现。
- 既有 `lifecycle/crossing/concurrent` 三个演练在同一栈全部通过（`drill.run --workflow all`
  退出码 0；concurrent 摄入 P95 88.85 ms、切换边界计数 19/9/100、两池均有完成）。
- 基线旧库（7 列 `leases`、无 `renewals`）用新代码启动后自动加列并回填
  `initial_ms=deadline-issued`，续期与三倍上限按回填值生效。
