# 独立并发历史验收

这组验收只通过公开 HTTP 协议取证，判定不导入 `current`，也不把生产
`/api/reconcile` 的 `matched` 标志当作结论。日志摘要链、固定前缀、双侧计数、
领取凭据的时间窗、租约到期与每个请求的“尝试/线路/结果”全部由
`audit.verify` 从记录中独立重算；生产自报只作为待核对的声明写进报告。

## 跑一整组

有 Compose 时：

```sh
docker compose up -d --wait
docker compose run --rm --no-deps audit
# 或者自行指定落盘位置
docker compose run --rm --no-deps audit \
  python -m audit.run --history /tmp/accept-history.json --report /tmp/accept-report.json
```

没有 Docker 时，用同一份代码起三个真实进程（各自的 SQLite、环回端口，
Redis 通知可不可达都不影响按日志追赶）：

```sh
python -m audit.local --root /tmp/bracket-audit --start
python -m audit.run --desk http://127.0.0.1:18098 \
  --pool-reed http://127.0.0.1:18099 --pool-mist http://127.0.0.1:18100 \
  --history /tmp/accept-history.json --report /tmp/accept-report.json
python -m audit.local --root /tmp/bracket-audit --stop
```

`--report` 同时把 `timing` 写进报告；整组从开始压测到报告写出在 45 秒预算内
（实测约 2 至 4 秒）。

`--report` 的 JSON 含：总裁决、逐项检查、逐请求证据、日志头与两侧固定前缀
摘要，以及四个对照。`--history` 是原始观测，可随时离线复验：

```sh
python -m audit.verify /tmp/accept-history.json
```

同一份历史重复核验会得到相同裁决和相同的 `history_digest`，报告里以
`idempotent_replay` 和 `disk_replay` 两处对照。

## 负载做了什么

- 4 路写入并发登记 `silt`，每路 16 条，共 64 条新请求；每条登记后立刻重投
  一次，核对返回原接收号。
- 2 路处理端持续领取并结算。两次方向相反的交接（reed→mist、mist→reed）
  在写入过程中分别约 1/4 与 3/4 处生效，所以领取和确认横跨两条线路与两次切换。
- 一条请求先领取、等租约过期、旧凭据被拒，再领取取得新尝试。
- 一条请求结算时不读取响应（客户端确实没有拿到回执），随后用同一凭据重投，
  必须拿到原结果且不出现第二条终止事件。
- 一条请求在切换前领取，切换后才确认：旧线在租期内仍合法，结果必须归给
  原签发尝试与原线路。
- 一条竞争交接：同一线路先后两张申请，先到者生效，后到者必须
  `stale_transfer`，不产生对外影响。
- 收尾时在日志头上固定前缀，从两个卷各取一份证明，再记录生产对账声明。

## 报告里的对照

| 对照 | 输入 | 期望 |
| --- | --- | --- |
| `legal_old_line` | 原始记录：旧线在租期内确认 | pass |
| `misattributed_old_attempt` | 把新尝试的确认改记到被替换的旧尝试；重封摘要链，总数与两侧摘要不变 | fail |
| `mislabelled_new_line` | 把旧线确认改记到切换后的新线路 | fail |
| `insufficient_evidence` | 去掉领取时间窗与线路，保留总数与结果 | undecided |

对照由 `audit.contrast` 从同一份记录确定性派生，因此总数、两侧前缀和日志长度
都保持相同，差异只在被检验的那一维。

## 判定口径

`pass` 表示按独立规则重算后与观测一致；`fail` 表示观测与规则矛盾；
`undecided` 表示记录缺少足以定案的证据。整组裁决取最重者：任一项 fail 即
fail，否则任一项 undecided 即 undecided。整组从开始压测到报告写出的时间窗
记录在 `timing`，并在 `time_budget` 里对照 45 秒预算。
