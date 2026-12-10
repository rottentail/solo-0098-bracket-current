# 汐签 · 持久领取线路

汐签接收索引维护请求，把可领取的工作在线交给苇口或岚口。值守员在浏览器固定交接前缀、办理切换、核对两侧状态。处理端走 HTTP，活跃旧租约可在切换后提交结果。

## 本地启动

使用 Docker 和 Compose。按钮与公开 API 共用同一运行环境。

```sh
docker compose build desk
docker compose up -d --wait
```

打开 `http://127.0.0.1:18898`。端口冲突时可在启动前设置 `CURRENT_PORT`。只有入口映射至宿主的回环接口。本地受信任实验环境中的接口允许直接操作。三个数据库分别保存在三个 Compose 卷；`docker compose down` 保留它们。Redis 仅用于即时通知，停用期间两侧仍按日志定期追赶。

## 试一轮真实流量

```sh
docker compose run --rm --no-deps load python -m drill.run
```

请在独立 Compose 运行区进行演练，保持各条带没有其他未完成的活动工作。演练针对 `shelf` 执行暂缓、过期和冲突，针对 `shoal` 正向及反向切换，针对 `silt` 执行四路发布和两路处理，保留发送时间、接收号、重投数量、结果及两个卷的前缀。演练使用新请求键，保留已完成数据，可在同一运行区再次执行。基线测试集延后。

撤回验收单独运行 `docker compose run --rm --no-deps load python -m drill.run --workflow withdraw`：64 条候选由四路并发登记并逐条重投，区间内交错其他发布者请求，区间外上下各有新请求，另有切流前旧线领取且过期的样本落在闭合区间内；四路领取与同一次撤回真实竞争，撤回在 500 ms 内返回整批逐项回执，随后核对重发、冲突、切流与两个卷的逐项去向。

## HTTP 交互

| 操作 | 路径 | 输入或观察 |
| --- | --- | --- |
| 登记 | `POST /api/intake` | `{"sender":"ops","key":"sample-1","band":"silt","item":"index-north-1"}` |
| 领取 | `POST /api/claim` | `{"band":"silt","lease_ms":4000}`，空闲时返回 `lease: null` |
| 处置 | `POST /api/settle` | `{"token":"领取返回的凭据","outcome":"done","delay_ms":0}`，另支持 `failed` 和 `defer` |
| 撤回区间 | `POST /api/withdrawals`（别名 `POST /api/withdraw`） | `{"sender":"ops","band":"silt","from":101,"to":164,"key":"wd-batch-7","reason":"字典用错"}`；`from`/`to` 为闭合接收号区间，返回含每条裁决的完整回执 |
| 撤回回执重取 | `GET /api/withdrawals/{id}` | 按撤回 id 取回与首次一致的逐项回执；`GET /api/withdrawals` 列最近回执 |
| 撤回双卷核对 | `GET /api/withdrawals/{id}/replicas` | 聚合苇口、岚口两卷复制到的同一逐项裁决 |
| 请求详情 | `GET /api/job/{id}` | 查看接收状态、处理历史、是否持有未过期租约及撤回裁决标记 |
| 固定前缀 | `POST /api/crossings` | `{"band":"silt","target":"mist"}` |
| 确认切换 | `POST /api/crossings/{id}/activate` | 候选落后或不可达返回 `409 candidate_unverified`，稍后仍可确认同一申请 |
| 对照两侧 | `GET /api/reconcile` | 固定日志前缀、累计接收与终止数量、两侧卷身份与摘要匹配 |
| 工作台视图 | `GET /api/state` | 各带线路、代次、按持久状态计数、最近请求、交接和撤回记录 |

撤回语义：一次撤回在单个写事务内裁决发布者、条带、闭合区间内的全部任务。从未签发租约（`ready` 且尝试号为 0）的任务裁决 `withdrawn/unclaimed`，状态置为 `withdrawn`，此后任何领取都不可见；已有领取或处置历史的任务一律裁决 `kept` 并附原因（`claim_first_live`、`lease_expired`、`deferred_requeued`、`terminal_*` 等），领取先成立的租约凭据与结果权不受影响，过期旧租约对应的任务仍按原规则重新领取。同一 `(sender,key)` 重复提交相同区间返回原回执（`replay:true`），同键不同区间返回 `409 withdrawal_conflict`。撤回事件进入顺序日志并复制到两个卷，逐序列可核对。

条带 `silt`、`shoal`、`shelf` 分别对应浅滩、沙洲、礁脊。线路 `reed`、`mist` 分别对应苇口、岚口。候选落盘前缀决定新领取可见范围。旧凭据允许在租期内按约交付，超过截止点后会重新领取。同一个已确认凭据按原结果重试可取得原回执。
