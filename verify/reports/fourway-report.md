# 四路持续登记演练报告（跨线案例织入）

- run: `20261210-030612-4e6775`
- 四路写线程 × 每路 24 条首发；首发样本 96；重投 96；结果登记 96
- **首发 P95 = 63.83 ms（阈值 250.0 ms，PASS）**；P50=8.95，MAX=118.07
- silt 消费者发放分布：{'reed': 7, 'mist': 89}；旧锚点线路：reed
- 双边卷核对：全部 matched

## 织入的跨线/生命周期检查点

### silt 持续流量中的切换 + 旧锚点
```json
{
  "ticket": {
    "origin": "reed",
    "target": "mist",
    "epoch": 1,
    "fence": 22
  },
  "activated_volume": "80308bc92bd37007",
  "old_anchor_result": {
    "id": 1,
    "pool": "reed",
    "epoch": 1,
    "event": 30
  }
}
```
### shoal 跨线全套（正向/竞争/新线/旧线/反向）
```json
{
  "forward": {
    "id": "488eaa0b50858044f3f999f0",
    "origin": "reed",
    "target": "mist",
    "epoch": 1
  },
  "stale": "stale_transfer",
  "new_result": {
    "pool": "mist",
    "epoch": 2,
    "event": 111
  },
  "old_result": {
    "pool": "reed",
    "epoch": 1,
    "event": 113,
    "replay_event": 113
  },
  "old_conflict": "outcome_conflict",
  "reverse": {
    "id": "6f22c12bc9114d8fc085108f",
    "origin": "mist",
    "target": "reed",
    "epoch": 2,
    "volume": "f4f07d45d6a859c8"
  }
}
```
### shelf 截止/重领
```json
{
  "job": 120,
  "old_rejected": "lease_elapsed",
  "second_event": 187,
  "replay_event": 187,
  "conflict": "outcome_conflict"
}
```
### shelf 暂缓到点
```json
{
  "job": 188,
  "delay_hidden": true,
  "redrive_attempt": 2,
  "event": 202
}
```
