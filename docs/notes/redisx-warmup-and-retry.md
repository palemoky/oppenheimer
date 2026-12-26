# go-redis 的两件事：预建的连接没有握手，超时的脚本会被再执行一遍

2026-12-26 查证的。起因是 12-26 修偶发失败的测试时子 Agent 报的两个疑点（当时没有查证）。这里是读 go-redis v9.23.0 的源码加一个临时测试（跑完删了，做法写在下面，可以重做）得到的结论。查证的时候代码没有改；**随后主人说按建议做，改了什么见最后一节和 [ADR-0088](../adr/0088-idempotent-gate-adjust-and-pool-handshake.md)**。下面的表写的是改之前的样子。

## 一、连接池“启动时建满”建的只是 TCP 连接

`redisx.DefaultPoolSize` 的注释说“固定大小、预先建满之后，突发的请求排队等现成的连接”。

- **机制**：go-redis 的 `checkMinIdleConns` 调 `addIdleConn`，后者只 `dialConn`（TCP，有 TLS 的话加 TLS），连接以 CREATED 状态放进空闲列表；`HELLO`、认证、`SELECT`、`CLIENT SETINFO` 在 `initConn` 里做，而 `initConn` 是这条连接**第一次被取出来用**的时候才调（`internal/pool/pool.go` 的 `addIdleConn`、`redis.go` 的 `initPooledConn`）。`redisx.waitWarm` 等的是 `PoolStats().IdleConns` 够数，数的是这些只有 TCP 的连接。
- **实测**（本机 Redis）：`redisx.Open` 默认配置返回之后，池里 32 个连接，`CLIENT LIST` 里 `cmd=NULL`（从来没有执行过命令）的多了 31 个：只有开头那次 `PING` 用过的一个握过手。32 个并发命令把每个连接各用一次之后，`cmd=NULL` 的回到 0；第一次使用比之后多花的时间最长 12 毫秒（本机、32 个同时握手）。
- **注释里哪些还成立**：它要避开的是“新连接没有往返时间的样本，第一个包丢了要等 1 秒的初始重传”。TCP 三次握手已经做完，往返时间的样本有了，之后丢包的重传是两百毫秒量级。这一条成立。
- **不成立的**：连接不是“现成的”。启动之后的第一波请求，每个连接的第一条命令前面多一次握手的往返，算在调用方的时限里（闸门是 300 毫秒）。握手等的时间是“调用方剩下的时限”和 `DialTimeout` 里短的那个，超时了这条命令就失败，go-redis 不重试握手的超时。集群里一次往返不到 1 毫秒，平时看不出来；丢一个包（两百毫秒的重传）就会吃掉 300 毫秒里的大半。
- **要真的预热**：`Open`、`OpenLazy` 在 `waitWarm` 之后并发发 `PoolSize` 个各占住连接一小会儿的命令（临时测试里用的是 `BLPOP 一个不存在的键 0.2`），每个连接就都握过手了。只发 `PING` 不行：一个连接可以连着接好几个 `PING`，别的连接轮不到。

## 二、回复超时之后脚本会被再执行，条件是调用方的时限比 `ReadTimeout` 长

- **机制**：`redisx` 不设 `MaxRetries` 时用 go-redis 的默认值 3。一条命令读回复超时，`_process` 把 `retryTimeout` 置 1（普通命令都是，只有自带读超时的阻塞命令不是），`shouldRetry` 对网络超时答“重试”，对 `context.DeadlineExceeded` 答“不重试”。`redisx` 开着 `ContextTimeoutEnabled`，连接上的读时限取“调用方 ctx 的截止时间”和“现在加 `ReadTimeout`（1 秒）”里早的那个：
  - 调用方的时限不超过 1 秒：先到的是 ctx，重试之前的退避（`internal.Sleep(ctx, …)`）立刻因为 ctx 结束而返回，**不会发第二次**。
  - 调用方的时限超过 1 秒（或者没有时限）：先到的是 `ReadTimeout`，是网络超时，退避 8 毫秒起再发一次，最多 3 次。脚本第一次其实执行了、只是回复晚到的话，它就被执行了两遍，而且**调用方看到的是成功**，拿到的是第二次的返回值。
- **实测**：在 Redis 前面放一个转发，把一份回复扣住 1.5 秒（请求照常送到，脚本已经执行）。脚本是 `INCR` 一个键。

  | 调用方的时限 | `MaxRetries` | 调用方看到的 | 脚本实际执行 |
  |---|---|---|---|
  | 5 秒 | 默认 | 值 2，没有错误，耗时 1.03 秒 | 2 次 |
  | 2 秒 | 默认 | 值 2，没有错误，耗时 1.03 秒 | 2 次 |
  | 1 秒 | 默认 | `context deadline exceeded` | 1 次 |
  | 300 毫秒 | 默认 | `context deadline exceeded` | 1 次 |
  | 5 秒 | -1 | `i/o timeout`，1.0 秒 | 1 次 |

- **什么时候会真的碰到**：Redis 停顿 1 秒以上（AOF 重写、`fsync` 卡住、主从切换的那一下），请求已经在它的接收缓冲区里。客户端超时后关掉连接、在新连接上重发；Redis 恢复后先把缓冲区里的那条执行掉，再执行重发的那条。丢一个包不够：建好的连接重传只要两百毫秒左右。

### 现在的调用方各在哪一边

| 调用 | 时限 | 会不会被执行两遍 | 执行两遍的后果 |
|---|---|---|---|
| 受理路径上的闸门调用（order、coupon 的 `gateTimeout`） | 300 毫秒 | 不会 | |
| order 的 `markTimeout` | 500 毫秒 | 不会 | |
| order 回收任务（`reapCallTimeout`）、coupon 落库和回收（`landGateTimeout`） | 1 秒 | 不会（ctx 比读时限早到） | **放长到 1 秒以上就会**：`ReturnIfUnclaimed` 第二次答“占用不在了”，回收数少记；`Reject` 第二次答“没有结束”，`rejectHold` 就不记 `claimsLost`、不打那条“闸门放了、库拒了”的日志，丢失的人没有留痕 |
| inventory 的 `gate.Settle`、`gate.Return`（跟着 RPC 的 ctx，边车预算 1 秒或 3 秒加 500 毫秒） | 超过 1 秒 | 会 | 没有：脚本先看占用还在不在，第二次是空操作；返回值这里不用 |
| **inventory 对账的 `gate.Adjust`**（`skuTimeout`） | 2 秒 | **会** | **增量加了两遍**。脚本是“读出来加上 delta 再写回去”，不是幂等的。往下修（闸门偏大）会多减一份，闸门比 MySQL 小，少卖，要等对账再连续看到 `rounds` 轮同样的偏差才修回来；往上修有 `maxAvail` 封顶，不会超过 MySQL 的可售数，不会多卖 |
| gateway 的限流 | 20 毫秒 | 不会（而且 `MaxRetries=-1`） | |

没有逐个核对时限的：`pkg/lock` 的加锁脚本（`SET NX` 加 `INCR`：第二次会看到锁已经被占、返回 0，调用方以为没拿到，锁却要到过期才放）、risk 的窗口计数（`HINCRBY`：会多数一次，偏向更严）。它们的调用方时限超过 1 秒的话同样会碰到。

## 改了什么（2026-12-26，主人说“都按建议做”；[ADR-0088](../adr/0088-idempotent-gate-adjust-and-pool-handshake.md)）

查证完这里列过三条建议，第一条是“闸门、锁、计数用的客户端把 `MaxRetries` 设成 -1，或者只改 `Adjust`”。动手之后做的是后一半，前一半写了又撤了：

1. **`Adjust` 带操作号，同一个操作号只加一遍；客户端的重试不关。**撤掉“不重试”的原因：设计文档 1d 的 4.16 在 `Hold` 上遇到过同一件事，当时定的就是“做成幂等的，不关重试”；而且除了 `Adjust`，别的几处（锁、计数、`Reject`）关掉之后调用方自己重试时是同样的局面，并不解决；关掉还有代价（主从切换时没有人替调用方换连接重发，以前的切换实验的数不能再用）。这里原先写的“带上读到的值、不一致就不改”也不成立：对账读和改之间并发的扣减是常态，热的 SKU 永远修不上。
2. **`Open`、`OpenLazy` 等到每个连接都握过手。**做法不是 `BLPOP`，是同时占住 n 个连接（`client.Conn()`）各发一个 `PING`。
3. `reapCallTimeout`、`landGateTimeout` 旁边写了“不要超过 Redis 的读超时”。

顺着又核对了上面“没有逐个核对时限的”两处：加锁的时限是锁的 TTL、risk 写特征的时限是 2 秒，都超过 1 秒，都碰得到。**都没有改**，后果和要改的话怎么改在 ADR 的“没有做的”一节。

## 临时测试是怎么做的

放在 `pkg/redisx` 里的一个 `_test.go`，`OPPENHEIMER_TEST_REDIS_ADDR=127.0.0.1:6379 go test -run … ./redisx/`。留下来的版本是 `pkg/redisx/warm_test.go` 的两个用例和 `pkg/testredis` 的 `Proxy`（时间缩短了）。

- 预热：一个只有 1 个连接的客户端当观察者，`CLIENT LIST` 里数 `cmd=NULL` 的行；`redisx.Open` 前后各数一次；再用 32 个并发的 `BLPOP … 0.2` 把每个连接用一次，再数。
- 重试：测试里起一个 TCP 转发（客户端到 Redis 的方向立刻转，Redis 到客户端的方向在开关打开之后把下一份数据扣 1.5 秒，只扣一次）。客户端经过转发连 Redis，池子 2 个连接，先各用一次（握手、装脚本），打开开关，带着不同的时限跑一次 `INCR` 的脚本，等 2 秒后直连 Redis 读那个键。
