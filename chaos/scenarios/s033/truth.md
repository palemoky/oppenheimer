# s033 的答案

## 标准根因

gateway 的所有 Pod 到缓存 Redis（`redis-cache`，Redis Cluster）的网络不通（包被丢掉，不是拒绝连接）。gateway 只用这个 Redis 做一件事：按用户加接口、按接口的限流。
问不到 Redis 时限流退回进程内的同一套规则（ADR-0019、ADR-0035）：请求不失败、不放行也不拒绝，但每个副本各算各的，总的限额变成配置的副本数倍。

## 定位必需的关键证据

- `gateway_ratelimit_fallbacks_total` 的速率接近 gateway 的全部请求数（平时接近 0）；`RateLimitFallingBack`（warning）在注入后约 6 分钟响。
- gateway 的日志里是限流问 Redis 超时（`i/o timeout`、超过 20 毫秒的时限），两个副本都有。
- Redis 一侧一切正常：`RedisDown`、`RedisClusterUnhealthy` 不响，order 和 inventory 的缓存命中率不变，从别的 Pod 连 `redis-cache` 是通的。
- 节点的 CPU 不高（排除手册里“节点 CPU 满了导致超时”的那个原因）。

## 容易误判成的原因

- 缓存 Redis 坏了（它是好的，只有 gateway 连不上）。
- 节点 CPU 满了、过载（没有压测时 CPU 很低；有压测时看 Redis 的延迟和别的服务的缓存是不是正常）。
- gateway 自己有问题、去重启它（重启后新的 Pod 是新地址，注入按标签选 Pod，仍然被挡）。

## 备注

- 做这个场景的直接原因：`RateLimitFallingBack` 2026-11-23 改成按比例之后没有真实触发过（设计 4b 第 5 节），s029 只有不到 2% 的退回，够不着一成。
- 用户看不到任何现象：没有失败的请求，延迟的变化在噪声里（连续失败 5 次之后约 1 秒内不再问 Redis，每秒只有几个请求各多等 20 毫秒）。
- **集群实测（2026-11-29，`r20261129-155817-5fe9`，`oppenheimer`，只有探针流量每秒 5.4 个请求，12 分钟到时自己结束）**：15:58:17 注入，一分钟内退回的速率等于 gateway 的全部请求（每秒 5.4，比例 1.0）；
  `RateLimitFallingBack` 约 15:59 进入 pending，**16:04 响**（注入后约 6 分钟），这是它改成按比例之后第一次真实触发。gateway 的日志每秒一条 `rate limiter primary failed, falling back to the local limiter`（`context deadline exceeded`，连续失败数一直涨）。
  gateway 没有 5xx，探针没有失败，别的告警没有响。16:10:17 到时撤掉，下一次试探成功，退回归零。触发了一次 Agent 诊断。标了 `blind: yes`。
