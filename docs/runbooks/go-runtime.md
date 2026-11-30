# Go 运行时：协程泄露、卡住、死锁，和怎么用 pprof 看

覆盖的告警：没有。不挂在告警上，从现象进来；相关的告警见下面“这条告警在说什么”。

## 这条告警在说什么

这份不是从告警进来的，是从现象进来的。常见的说法和原文：

- “协程（goroutine）泄露”“goroutine 数一直涨不回落”“内存一直涨”：`go_goroutine_count` 单调上升。
- “服务卡住了”“请求都不返回”“没有报错但是不动了”“消费不动了”：进程活着、探针可能还是好的，但某条路径上的协程都停在同一个地方。
- “死锁了”：Go 自己能检测到的只有一种，所有协程都睡了，进程直接崩，日志里是 `fatal error: all goroutines are asleep - deadlock!`。服务里有网络监听和定时器，这个报错在线上几乎看不到，更常见的是**部分协程互相等**，进程不崩也不动，运行时不会报。
- 调用方报 `context deadline exceeded`（gRPC 是 `DeadlineExceeded`）：下游处理不过来或者卡住了，是结果，不是原因。

可能同时响的现有告警：

- 内存涨到 limit：[container-memory.md](container-memory.md)（`ContainerMemoryNearLimit`、`ContainerOOMKilled`）。协程泄露常常先表现成这个。
- 消费不动：[consumer-blocked.md](consumer-blocked.md)、[order-backlog.md](order-backlog.md)。
- 边车摘除：[mesh-ejection.md](mesh-ejection.md)、[mesh-overflow.md](mesh-overflow.md)；卡住的副本超时，被边车算成失败。
- 指标没了：[service-metrics-missing.md](service-metrics-missing.md)（进程崩了或者整个冻住）。
- SLO 的延迟和可用性告警（`slo-order-create-latency.md` 等）。
- 服务连接数、`CLOSE_WAIT` 涨：[tcp-connection-states.md](tcp-connection-states.md)。
- 卡在 MySQL 的锁上：[mysql-locks.md](mysql-locks.md)。

## 影响

- 泄露：慢性的，内存和调度开销一点点涨，最后 OOMKilled 重启（重启之后现场没了，所以要趁它还在的时候抓）。
- 卡住：这个副本上的请求或分区上的消息停住，调用方超时；副本被边车摘除后流量挪到别的副本，剩下的副本压力变大。
- 没有数据风险本身：订单、库存的写入都是幂等的，卡住的操作要么没提交、要么提交了；以对账差异为 0 收尾（[recon.md](recon.md)）。

## 先看什么

1. 哪个服务、涨不涨（指标是 OTLP 推上来的，服务名在 `service_name` 标签上）：

   ```sh
   scripts/cluster/monitoring.sh promql 'go_goroutine_count{k8s_namespace_name="oppenheimer"}'
   scripts/cluster/monitoring.sh promql 'deriv(go_goroutine_count{k8s_namespace_name="oppenheimer"}[30m])'
   ```

   正常的是随负载起落、回到基线；一直涨、负载下去了也不降的是泄露。**先抓现场再重启**。
2. 抓 goroutine 剖析。pprof 开在 `DEBUG_ADDR`，集群里是 `127.0.0.1:6060`，只在回环上监听，不进 Service，只能端口转发（`deploy/charts/service/values.yaml`、`pkg/app/debug.go`）：

   ```sh
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer port-forward deploy/<服务> 6060:6060
   ```

   另开一个终端：

   ```sh
   go tool pprof -top http://127.0.0.1:6060/debug/pprof/goroutine
   curl -s 'http://127.0.0.1:6060/debug/pprof/goroutine?debug=2' > goroutine.txt
   ```

   `-top` 按栈聚合，看哪个栈上的协程最多；`debug=2` 是每个协程一段完整的栈，带状态和已经等了多久（`[chan receive, 37 minutes]`、`[select, 12 minutes]`、`[semacquire, 5 minutes]`）。同一个栈有成千上万个、等了很多分钟，就是泄露点；很多协程停在同一把锁的 `sync.(*Mutex).Lock` 或 `semacquire` 上，是在争锁或死锁。
3. 隔几分钟再抓一份对比：`go tool pprof -top -base 第一份.pb.gz 第二份.pb.gz`（先把 `/debug/pprof/goroutine` 不带 `debug` 的输出存成 `.pb.gz`）。涨的栈就是泄露的栈。
4. 日志里有没有 panic、`context deadline exceeded` 刷屏、重复的重试：`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer logs deploy/<服务> --since=30m | rg -i 'panic|deadline|retry'`。
5. 让诊断 Agent 抓：它的 `pprof_capture` 工具支持 `cpu`、`goroutine`、`heap`、`mutex`、`block` 五种（`services/agent/internal/tool/pprof/pprof.go`），只连 `oppenheimer` 命名空间里 Pod 的调试端口，不改被诊断的进程；给模型的是摘要，原始的 `.pb.gz` 落在运行记录的 `raw/` 里，可以拿去 `go tool pprof`。

## 常见的原因和各自的处理

按栈里看到的东西对：

1. **停在 channel 收发上（`chan send`、`chan receive`），数量随请求涨。** 典型泄露：起了协程、往无缓冲 channel 写，没人读，或者读的一方因为 ctx 取消提前走了。看栈顶往上第一个本仓库的函数，改成 `select` 加 `ctx.Done()`，或者给 channel 留缓冲。重启是止血。
2. **停在网络读写上（`IO wait`、`netpoll`），等了很久。** 对端没有回应又没有超时。本仓库的规矩是所有跨进程调用带 ctx 和超时（AGENTS.md）；漏了超时的调用点就是这里。也会在 [tcp-connection-states.md](tcp-connection-states.md) 里表现为 `CLOSE_WAIT` 或 `ESTABLISHED` 一直不降。
3. **停在 `sync.Mutex.Lock`、`sync.WaitGroup.Wait`、`semacquire`。** 争锁或者死锁（两把锁相反顺序拿、持锁时调了会回来拿同一把锁的函数、`Wait` 的数对不上）。看持锁的协程在干什么：`debug=2` 里搜这把锁的持有者。要看争用的统计，抓 `mutex`、`block` 剖析：

   ```sh
   go tool pprof -top http://127.0.0.1:6060/debug/pprof/mutex
   go tool pprof -top http://127.0.0.1:6060/debug/pprof/block
   ```

   这两个**默认不采样、取到是空的**。`order`、`inventory`、`payment`、`orderindex`、`gateway` 的 values 里设了 `DEBUG_MUTEX_FRACTION: "100"`、`DEBUG_BLOCK_RATE: "1ms"`（`deploy/cluster/services/*.yaml`）；`cdc` 没设，剖析是空的。采样只能在启动时由环境变量打开，改了要重启 Pod，抓不到现场，Agent 也不会替你打开。
4. **停在 MySQL、Redis、Kafka 的客户端调用里。** 依赖慢了或者连接池耗尽（`database/sql` 的 `conn` 等待、go-redis 的 pool 等待）。去看 [mysql-connections.md](mysql-connections.md)、[mysql-locks.md](mysql-locks.md)、[redis-down.md](redis-down.md)。池满时协程数会随请求涨，看着像泄露，依赖恢复后会降下来；真泄露是不降。
5. **`fatal error: all goroutines are asleep - deadlock!`。** 进程已经崩了，容器重启。栈在上一个容器的日志里：`kubectl -n oppenheimer logs <pod> --previous`。按里面列出的协程栈找谁在等谁。
6. **GC 或内存压力引起的卡顿，不是真卡住。** 抓 `heap` 和 `cpu` 看，和 [container-memory.md](container-memory.md) 对照（`GOMEMLIMIT` 设在 limit 的约 90%，接近时 GC 变得频繁，见该文件第 5 条）。

处理的总顺序：先抓 `goroutine?debug=2` 存下来，再重启那个副本（`kubectl -n oppenheimer rollout restart deploy/<服务>` 会重启全部，只重启一个就删那个 Pod），再按栈改代码。重启不能代替找原因：泄露会回来。

## 怎么确认恢复了

- 协程数回到基线并随负载起落：`scripts/cluster/monitoring.sh promql 'go_goroutine_count{k8s_namespace_name="oppenheimer",service_name="<服务>"}'`，看 1 小时以上的趋势，不是几分钟。
- 内存占比有余量：见 [container-memory.md](container-memory.md) 的“怎么确认恢复了”。
- 卡住的是消费者，确认积压在降：[consumer-blocked.md](consumer-blocked.md)。
- 涉及订单、库存的，跑一次对账，差异为 0：`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer create job --from=cronjob/recon-hourly recon-manual-$(date +%H%M)`。

## 怎么人为触发它

还没有专门的办法。通用的做法（没有在这个系统上试过）：在本机或测试环境写一个小程序，起协程往没人读的 channel 写，看 `go_goroutine_count` 和 `goroutine` 剖析里的栈怎么对应；不要在长期运行的服务上做。

## 历史

（还没有按这份处理过）
