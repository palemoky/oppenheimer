# 连接状态：CLOSE_WAIT、TIME_WAIT 和连接数涨

覆盖的告警：没有。不挂在告警上，从现象进来；相关的告警见下面“这条告警在说什么”。

## 这条告警在说什么

这份是从现象进来的。常见的说法：

- “服务端出现大量 `CLOSE_WAIT`”“`CLOSE_WAIT` 一直不降”。
- “`TIME_WAIT` 好几万”“端口用完了”“连接数涨”。
- 报错原文：`dial tcp ...: connect: cannot assign requested address`（本端端口用完，多半是短连接太多）、`connection reset by peer`、`broken pipe`、`use of closed network connection`、`context deadline exceeded`、MySQL 的 1040、1203（连接数到上限，见 [mysql-connections.md](mysql-connections.md)）。

先记住两个状态各自说明什么：

- **`CLOSE_WAIT`**：对端已经发了 FIN（关了），**本端的应用还没有 `close`**。内核在等应用动手，不会自己消失。数量持续涨或者不降，说明本进程里有代码没有关连接：协程卡住了、泄露了，或者忘了关响应体。这是应用的问题，不是网络的问题。
- **`TIME_WAIT`**：本端**主动关闭**之后的正常状态，保留约 60 秒（Linux 固定值），防止旧包串到新连接里。短连接多时会很多，**本身不是故障**，只有在端口真的用尽（上面的 `cannot assign requested address`）或者说明有地方不复用连接时才要处理。
- `ESTABLISHED` 涨：真有那么多活跃连接，或者对端不回应、本端也没有超时，连接挂着。

可能同时响的现有告警：

- 服务里协程卡住、泄露：[go-runtime.md](go-runtime.md)；内存涨：[container-memory.md](container-memory.md)。
- 边车摘除、连接溢出：[mesh-ejection.md](mesh-ejection.md)、[mesh-overflow.md](mesh-overflow.md)。
- MySQL 连接数：[mysql-connections.md](mysql-connections.md)；等锁占着连接：[mysql-locks.md](mysql-locks.md)。
- Redis 连不上或慢：[redis-down.md](redis-down.md)。
- 入口 5xx：[ingress-gateway-5xx.md](ingress-gateway-5xx.md)。

## 影响

- `CLOSE_WAIT` 多：每个占一个文件描述符和一点内存，对应的协程多半也还在（泄露）。涨到进程的 fd 上限就 `too many open files`，新连接和新文件都开不了。
- `TIME_WAIT` 多：对业务本身没有影响，内核只留一个很小的记录；端口耗尽时新的出站连接失败。
- 没有数据风险。涉及订单的以对账差异为 0 收尾（[recon.md](recon.md)）。

## 先看什么

1. **先在 Prometheus 里看，不用进 Pod。** 服务的指标里没有 TCP 状态，但有协程数：`scripts/cluster/monitoring.sh promql 'go_goroutine_count{k8s_namespace_name="oppenheimer"}'`。`CLOSE_WAIT` 涨时协程数通常也在涨。MySQL 的连接数：`scripts/cluster/monitoring.sh promql 'mysql_global_status_threads_connected'`。
2. **服务的镜像里没有 `ss`、`netstat`，也没有 shell。** 镜像是 distroless 的 `static-debian13:nonroot`（`deploy/docker/Dockerfile` 里写明“不能 exec 进去调试，需要时用 kubectl debug 挂临时容器”）。所以要看连接状态，用临时容器共享这个 Pod 的网络命名空间（没有在这个集群上核对过，镜像和权限要自己确认）：

   ```sh
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer debug -it pod/<pod> --image=nicolaka/netshoot --target=<容器名> -- sh
   ss -tan state close-wait | head
   ss -tan | awk 'NR>1{c[$1]++} END{for(s in c) print s, c[s]}'
   ss -tanp state close-wait | awk '{print $5}' | sort | uniq -c | sort -rn | head
   ```

   最后一条按对端地址聚合：看 `CLOSE_WAIT` 都是连向哪里的（MySQL、Redis、Kafka、别的服务的 ClusterIP）。换成别的带 `ss` 的镜像也行；集群拉镜像要经过 R2S 代理，超时先怀疑网络。另一个办法是在 Pod 所在的节点上进它的网络命名空间（`nsenter -t <进程号> -n ss -tan`），同样没有核对过。
3. 进程的 fd 数在涨吗：`ls /proc/<pid>/fd | wc -l`（临时容器里要共享进程命名空间才看得到，`--target` 会做到）。
4. 哪个服务、哪一跳。服务之间的调用都经 Envoy 边车（Istio）：出站流量被 Pod 里的 iptables 转给边车（推断，没有在这个集群上核对过连接表的样子），所以应用看到的连接和边车到下游的连接是两段：应用这一段没问题不等于下游没问题，`ss` 里的对端地址也可能不是下游的真实地址。看边车的统计：`kubectl -n oppenheimer exec <pod> -c istio-proxy -- pilot-agent request GET stats | rg 'cx_active|cx_destroy|rq_timeout'`（边车容器里有 `pilot-agent` 和 curl，没有核对过）。

## 常见的原因和各自的处理

1. **`CLOSE_WAIT`：应用忘了关。** Go 里常见的是 HTTP 客户端拿到响应后没有 `resp.Body.Close()`（也没读完），或者 `database/sql` 的 `Rows` 没关；连接都留在应用手里，对端关了就成 `CLOSE_WAIT`。抓协程剖析，找停在 `net/http.(*persistConn).readLoop` 或 `database/sql` 里的大量协程（[go-runtime.md](go-runtime.md)）。处理：改代码，重启止血。
2. **`CLOSE_WAIT`：协程卡住，没有机会去关。** 对端超时关了，本端那个协程还在等别的东西（锁、channel）。栈里它不在网络读写上。处理同 [go-runtime.md](go-runtime.md)。
3. **`CLOSE_WAIT` 对着 MySQL。** MySQL 的 `wait_timeout` 或 KILL 关掉了空闲或被杀的连接，应用的池还以为连接可用。`pkg/mysqlx` 设了 `ConnMaxLifetime` 30 分钟、`ConnMaxIdleTime` 5 分钟（`pkg/mysqlx/mysqlx.go`），池会把旧连接换掉，所以正常情况下不该堆积。堆积了就是有连接被借走没还（事务没 `Commit` 或 `Rollback`，见 [mysql-locks.md](mysql-locks.md)）。
4. **滚动更新或摘流时的 `CLOSE_WAIT`。** 服务收到退出信号后先摘流（`DRAIN_DELAY`，readyz 变 503），再优雅停止：HTTP 用 `Shutdown`，gRPC 用 `GracefulStop`，超时强制关闭（`pkg/app/http.go`、`pkg/grpcx/grpcx.go`；`terminationGracePeriodSeconds` 45 秒，`deploy/charts/service/values.yaml`）。这段时间有一些在途连接是正常的，几十秒内回落。不回落才是问题。
5. **`TIME_WAIT` 多：短连接。** 本端主动关的连接多。看 `ss -tan state time-wait` 的对端：对着某个下游的出站连接多，说明那个客户端没有复用连接（每次请求新建、用完就关）。gRPC 默认复用一条 HTTP/2 连接，go-redis 和 `database/sql` 有池，正常不会产生大量 `TIME_WAIT`；探针、压测工具（k6）、`curl` 之类每次新建连接会产生。入口的 gateway 对外的 `TIME_WAIT` 由客户端行为决定，压测时多是预期。处理：复用连接，不要靠调内核参数（不要开 `tcp_tw_recycle`，它已经被移除；`tcp_tw_reuse` 也要先想清楚再改）。
6. **边车自己的连接池或空闲超时。** 边车到下游的连接数受 `http2MaxRequests` 等限制（`deploy/cluster/mesh/*.yaml`，看 [mesh-overflow.md](mesh-overflow.md)），超过的立刻返回 `UNAVAILABLE`，不是连接堆积。mesh 配置里没有单独设空闲超时和 TCP keepalive，用的是 Istio 的默认值（没有逐项核对）。
7. **gateway 的 HTTP 服务器。** `ReadHeaderTimeout` 5 秒（`pkg/app/http.go`），其余的读写和空闲超时没有设（没有设就是不限）。空闲的长连接不会被服务端主动关，客户端不关就一直 `ESTABLISHED`；这是设计上的选择还是遗漏没有查过。

## 怎么确认恢复了

- `ss -tan state close-wait | wc -l` 回到个位数并且不再涨，隔几分钟看两次。
- 协程数、内存回到基线：`scripts/cluster/monitoring.sh promql 'go_goroutine_count{k8s_namespace_name="oppenheimer",service_name="<服务>"}'`。
- 报错不再出现：`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer logs deploy/<服务> --since=15m | rg -i 'reset by peer|broken pipe|cannot assign|too many open files'` 没有输出。
- 涉及订单的，跑一次对账，差异为 0：`KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n oppenheimer create job --from=cronjob/recon-hourly recon-manual-$(date +%H%M)`。

## 怎么人为触发它

还没有专门的办法。通用的做法（没有在这个系统上试过）：在测试环境写一个小服务，HTTP 客户端拿到响应不关 `Body`，另一端关闭，用 `ss` 看 `CLOSE_WAIT` 的增长；`TIME_WAIT` 用不带 keepalive 的客户端循环请求就能得到。不要在长期运行的服务上做。

## 历史

（还没有按这份处理过）
