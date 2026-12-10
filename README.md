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

## 生命周期统一裁决与可重跑核对（r007）

领取资格、既有回执重投、旧尝试超期与重领四类规则已收拢到 `current/lifecycle.py` 一处纯裁决（显式毫秒时间 + 事务内已读事实），`POST /api/claim`、`POST /api/settle` 与 `GET /api/job/{id}` 共用同一真值表；竞争正确性由写事务与 `BEGIN IMMEDIATE` 串行化保住。

无 Docker 也可重跑完整核对（仅需 Python 3.11+ 标准库，自动用基线提交 `4925b1a` 导出对照快照、在回环端口启动三套真实服务）：

```sh
bash verify/run_all.sh                 # 规则矩阵 + 30 组前后对照 + 四路演练 + 存量兼容
python3 verify/qa.py compare --groups G12,G22,G24,G26,G31
python3 verify/qa.py drill             # 四路持续登记，首发 P95 闸门 250ms
python3 verify/qa.py compat            # 基线数据与原凭据升级后可读可用
```

对照报告在 `verify/reports/comparison-report.md`（HTTP 状态、可领取性、事件因果逐项比对），四路演练报告在 `verify/reports/fourway-report.md`，存量兼容报告在 `verify/reports/compat-report.md`。Compose 内可直接运行新增的四路工作流：`docker compose run --rm --no-deps load python -m drill.run --workflow fourway`。

## HTTP 交互

| 操作 | 路径 | 输入或观察 |
| --- | --- | --- |
| 登记 | `POST /api/intake` | `{"sender":"ops","key":"sample-1","band":"silt","item":"index-north-1"}` |
| 领取 | `POST /api/claim` | `{"band":"silt","lease_ms":4000}`，空闲时返回 `lease: null` |
| 处置 | `POST /api/settle` | `{"token":"领取返回的凭据","outcome":"done","delay_ms":0}`，另支持 `failed` 和 `defer` |
| 请求详情 | `GET /api/job/{id}` | 查看接收状态、处理历史、是否持有未过期租约 |
| 固定前缀 | `POST /api/crossings` | `{"band":"silt","target":"mist"}` |
| 确认切换 | `POST /api/crossings/{id}/activate` | 候选落后或不可达返回 `409 candidate_unverified`，稍后仍可确认同一申请 |
| 对照两侧 | `GET /api/reconcile` | 固定日志前缀、累计接收与终止数量、两侧卷身份与摘要匹配 |
| 工作台视图 | `GET /api/state` | 各带线路、代次、按持久状态计数、最近请求和交接记录 |

条带 `silt`、`shoal`、`shelf` 分别对应浅滩、沙洲、礁脊。线路 `reed`、`mist` 分别对应苇口、岚口。候选落盘前缀决定新领取可见范围。旧凭据允许在租期内按约交付，超过截止点后会重新领取。同一个已确认凭据按原结果重试可取得原回执。
