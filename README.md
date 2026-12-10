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

续期专项演练（12 条不同截止穿过一次切换 + 续期/到期重领竞争）：

```sh
docker compose run --rm --no-deps load python -m drill.run --workflow renewal
```

该演练在 `silt` 上用 12 个互不相同的领取时长：前 6 条在切换前由旧线（苇口）首发并在切换前后各续期一次，随后把 `silt` 切到新线（岚口），后 6 条由新线首发；全部续期调用统计 P95（要求 ≤ 200 ms，本机实测约 18–25 ms）。它还验证：同一续期操作顺序重投 3 次与 12 并发重发都只产生一个新截止；同键不一致内容返回 `409 renewal_conflict`；累计延长量恰好等于初次时长 3 倍时成立、再多 1 ms 返回 `409 renewal_cap_exceeded`；切换后旧凭据续期仍记旧线路/旧代次/同一次尝试，处置按同一领取登记。竞争部分在 `shelf` 上给出两条确定性次序（续期先成立则重领拿不到同一任务；到期重领先签发第 2 次尝试后，迟到续期得到 `409 lease_superseded`、旧凭据处置得到 `409 lease_elapsed`），并跑 14 轮边界偏移并发竞争，逐轮输出确切分类计数与“唯一生效状态”断言。无 Docker 环境可用 `python3 scripts/local_renewal_check.py renewal` 在本机拉起入口与两个镜像服务执行同一演练；`python3 -m unittest tests.test_renewal -v` 跑进程内集成测试。

## HTTP 交互

| 操作 | 路径 | 输入或观察 |
| --- | --- | --- |
| 登记 | `POST /api/intake` | `{"sender":"ops","key":"sample-1","band":"silt","item":"index-north-1"}` |
| 领取 | `POST /api/claim` | `{"band":"silt","lease_ms":4000}`，空闲时返回 `lease: null` |
| 续期 | `POST /api/renew` | `{"token":"领取返回的凭据","renew_key":"renew-op-1","extend_ms":1000}`，返回新截止；同一 `(token,renew_key)` 重投返回同一新截止（`replay:true`），同键不同内容返回 `409 renewal_conflict` |
| 处置 | `POST /api/settle` | `{"token":"领取返回的凭据","outcome":"done","delay_ms":0}`，另支持 `failed` 和 `defer` |
| 请求详情 | `GET /api/job/{id}` | 查看接收状态、处理历史、是否持有未过期租约 |
| 固定前缀 | `POST /api/crossings` | `{"band":"silt","target":"mist"}` |
| 确认切换 | `POST /api/crossings/{id}/activate` | 候选落后或不可达返回 `409 candidate_unverified`，稍后仍可确认同一申请 |
| 对照两侧 | `GET /api/reconcile` | 固定日志前缀、累计接收与终止数量、两侧卷身份与摘要匹配 |
| 工作台视图 | `GET /api/state` | 各带线路、代次、按持久状态计数、最近请求和交接记录 |

条带 `silt`、`shoal`、`shelf` 分别对应浅滩、沙洲、礁脊。线路 `reed`、`mist` 分别对应苇口、岚口。候选落盘前缀决定新领取可见范围。旧凭据允许在租期内按约交付，超过截止点后会重新领取。同一个已确认凭据按原结果重试可取得原回执。
