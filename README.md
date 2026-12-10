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
| 冻结对照 | `GET /api/reconcile/frozen` | 计数按同一冻结前缀计算，持续写入时仍可核对，供换版脚本使用 |
| 发放预检 | `POST /api/check` | `{"band":"silt"}`，报告当前线路、该线路是否可发放与最早可领取接收号，不消耗请求 |
| 工作台视图 | `GET /api/state` | 各带线路、代次、按持久状态计数、最近请求和交接记录 |
| 版本自述 | `GET /version` | 运行进程的构建版本、角色与健康标记，换版脚本据此核对容器内实际版本 |

条带 `silt`、`shoal`、`shelf` 分别对应浅滩、沙洲、礁脊。线路 `reed`、`mist` 分别对应苇口、岚口。候选落盘前缀决定新领取可见范围。旧凭据允许在租期内按约交付，超过截止点后会重新领取。同一个已确认凭据按原结果重试可取得原回执。

## 双边滚动换版

`rollout.entry` 是换版入口，读入两份目标版本与换版后要恢复的条带分布：

```json
{
  "reed_version": "reed-2.0.0",
  "mist_version": "mist-2.0.0",
  "layout": {"silt": "reed", "shoal": "mist", "shelf": "reed"}
}
```

```sh
# 在仓库根目录、有 Docker CLI 的主机上执行；入口需要调用 docker compose
python3 -m rollout.entry --request rollout/request.example.json
# 或者从标准输入读取
python3 -m rollout.entry < rollout/request.example.json
```

入口默认驱动当前目录的 Compose 项目（`--project` 可改），请求从标准输入或文件读取，断点写入 `--state` 指定的文件（默认 `rollout-state.json`）。它必须跑在有 Docker 访问权限的宿主机上，不能放进 desk 容器。

`layout` 是换版**之后**要恢复的分布，不要求与换版前一致；每个条带都必须给出归属。两份目标版本必须不同，否则无法核对是否换到了新版本。

一侧换版的固定次序是：先把该侧当前管的全部条带换到对侧，并用 `/api/check` 与一次真实领取证明对侧确实能发放；再在该侧停容器前取走一张旧线凭据；容器停止后立即登记这张旧凭据的结果，证明停线期间旧凭据仍可交付；然后以目标版本启动该侧并等待健康检查。健康检查不通过就把该侧回退到上一个已确认可用的版本，另一侧继续持有全部条带并发放，入口以退出码 `1` 结束并保留可续跑状态。

重跑同一请求会从实际运行状态接手：已经在新版本上的侧直接跳过，仍停在旧版本且条带已被对侧接管的侧，会先确认对侧仍在发放再停容器换版。两侧都完成后才按 `layout` 把条带换回去，最后核对两侧版本、各条带发放能力与两个卷的前缀。

版本核对读取的是容器内进程的 `/version` 自述，不是 Compose 请求的标签；镜像标签同时从正在运行的容器上读一次（`verify_versions` 的 `image` 字段），两者都会出现在最终报告里。

退出码：`0` 完成，`1` 被健康检查中断（状态一致，可重跑），`2` 请求无效，`3` 运行环境不可用。`--dry-run` 只打印步骤。

### 演练

本仓库提供的 `scripts/rehearse.py` 与 `scripts/drill_load.py` 用同一套编排逻辑在无容器引擎时以独立进程演练（真正的 `rollout.entry` 以 `--runtime local` 运行）：

```sh
# 换版主流程
python3 scripts/rehearse.py --request /tmp/r2.json --root /tmp/bracket-rollout \
  --fresh --start-reed reed-old --start-mist mist-old

# 让 mist 第一次以 mist-new 启动时健康检查失败，观察中断与回退
python3 scripts/rehearse.py --request /tmp/r2.json --root /tmp/bracket-rollout \
  --fresh --start-reed reed-old --start-mist mist-old --break-on mist=mist-new
# 用同一请求重跑，从真实运行状态接手
python3 scripts/rehearse.py --request /tmp/r2.json --root /tmp/bracket-rollout

# 四路首发、两路领取贯穿双边换版，断言首发 P95 ≤ 250 ms
python3 scripts/drill_load.py --request /tmp/r2.json --root /tmp/bracket-drill \
  --fresh --start-reed reed-old --start-mist mist-old
```

`drill_load.py` 在负载中启动换版入口，结束后用 `GET /api/job/{id}` 逐一核对每个首发请求都有且仅有一条终态结果、两个池都完成过工作，并报告 P95；不满足即失败退出。

