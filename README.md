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

请在独立 Compose 运行区进行演练，保持各条带没有其他未完成的活动工作。演练针对 `shelf` 执行暂缓、过期和冲突，针对 `shoal` 正向及反向切换，针对 `silt` 执行四路发布和两路处理，保留发送时间、接收号、重投数量、结果及两个卷的前缀。成组交接用 `--workflow group-normal`（两条带正常交接）和 `--workflow group-contention`（三条带申请后其中一条先被单条带交接移走）各跑 128 条首发，要求 P95 不超过 250 ms，且任一时刻的路由快照对整组条带全旧或全新。演练使用新请求键，保留已完成数据，可在同一运行区再次执行。基线测试集延后。

## HTTP 交互

| 操作 | 路径 | 输入或观察 |
| --- | --- | --- |
| 登记 | `POST /api/intake` | `{"sender":"ops","key":"sample-1","band":"silt","item":"index-north-1"}` |
| 领取 | `POST /api/claim` | `{"band":"silt","lease_ms":4000}`，空闲时返回 `lease: null` |
| 处置 | `POST /api/settle` | `{"token":"领取返回的凭据","outcome":"done","delay_ms":0}`，另支持 `failed` 和 `defer` |
| 请求详情 | `GET /api/job/{id}` | 查看接收状态、处理历史、是否持有未过期租约 |
| 固定前缀 | `POST /api/crossings` | `{"band":"silt","target":"mist"}` |
| 确认切换 | `POST /api/crossings/{id}/activate` | 候选落后或不可达返回 `409 candidate_unverified`，稍后仍可确认同一申请 |
| 成组申请 | `POST /api/groups` | `{"bands":["silt","shoal"],"target":"mist"}`，两条或三条条带一次固定同一候选与前缀 |
| 成组放行 | `POST /api/groups/{id}/activate` | 整组核对通过且各条带代次仍有效才同时生效；有一条被其他交接移走返回 `409 group_stale` 并列出受影响条带 |
| 成组查看 | `GET /api/groups/{id}` | 各条带原线路、代次、是否已放行，`phase` 为 `old` / `new` / `mixed` |
| 对照两侧 | `GET /api/reconcile` | 固定日志前缀、累计接收与终止数量、两侧卷身份与摘要匹配 |
| 工作台视图 | `GET /api/state` | 各带线路、代次、按持久状态计数、最近请求和交接记录 |

条带 `silt`、`shoal`、`shelf` 分别对应浅滩、沙洲、礁脊。线路 `reed`、`mist` 分别对应苇口、岚口。候选落盘前缀决定新领取可见范围。旧凭据允许在租期内按约交付，超过截止点后会重新领取。同一个已确认凭据按原结果重试可取得原回执。
