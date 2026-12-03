# 节点不在了（NotReady）

覆盖的告警：`KubeNodeNotReady`（critical）

## 这条告警在说什么

`kube_node_status_condition{condition="Ready",status="true"} == 0` 持续 2 分钟：某个节点的 Ready 条件不是 true。节点失联（断电、卡死、网络断了）后条件变成 Unknown，kubelet 自己报不健康时是 False，这个写法两种都算。kube-prometheus-stack 自带的那条 `for` 是 15 分钟，我们在 `deploy/cluster/monitoring/kube-prometheus-stack.yaml` 的 `defaultRules.disabled` 里把它关掉，在 `rules/platform.yaml` 里重写成 2 分钟。和自带的比，去掉了 `kube_node_spec_unschedulable == 0` 这个条件：下面的处理办法要先 cordon，带着它，cordon 一下告警就结束，节点却还没回来。

2 分钟的依据：节点失联约 50 秒后才变成 NotReady，再加 2 分钟，约 3 分钟收到通知，和 `KubeAPIDown` 的 3 分钟同一个量级。k3s 重启时节点 20 秒内回到 Ready，够不着这条。代价：节点重启（手工重启虚拟机、升级内核）超过 2 分钟会响一次。

出处：2026-12-02 的 K5 实验，工作节点 k3s-agent-1 强制断电 15 分钟，自带的 `KubeNodeNotReady` 没有响。

## 影响

卷全是 local-path，钉在节点上。节点不在时，上面的有状态 Pod（MySQL、Redis、Kafka）只能等它回来，或者切到另一个节点上的副本。

- 300 秒后，节点上的 Pod 被标成 Terminating。业务 Pod 和 cdc 的替身要重新调度，但另一个工作节点的内存 requests 已经 99%，而且业务 Pod 不许上 k3s-server，所以它们全部 Pending，一直到节点回来。
- 节点上有订单库主库时，那个库的下单被拒，直到手工切换（[mysql-switchover.md](../infra/mysql-switchover.md) 第二节）。
- 节点上是从库或 Redis 副本时，业务不受影响，但冗余没了，再掉一个就是事故。

时限：现在处理。先判断节点上有没有订单库主库，有就按下面第 2 条走。

## 先看什么

1. 节点和虚拟机的状态：

   ```sh
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl get nodes
   ssh ubt 'sudo virsh list --all'
   ```

2. 节点上有哪些有状态 Pod：

   ```sh
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl get pods -A -o wide --field-selector spec.nodeName=<节点>
   ```

3. 同时响的告警：`MySQLDown`、`MySQLSemiSyncFellBack`、`RedisDown`、`KafkaBrokerMissing`。K5 里这几条都比 `TargetDown` 早，它们指出节点上有什么。

## 常见的原因和各自的处理

1. **虚拟机关着。** `virsh list --all` 里状态是 shut off：

   ```sh
   scripts/cluster/on-host.sh vm.sh start <名字>
   ```

2. **节点卡死**（内存耗尽，不应答 ssh）：见 [node-memory.md](node-memory.md)。
3. **节点短时间回不来，而且上面有订单库主库。** 先 cordon 那个节点，再照 [mysql-switchover.md](../infra/mysql-switchover.md) 第二节提升从库：

   ```sh
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl cordon <节点>
   ```

4. **节点是非正常关机之后回来的**（断电、强制关机），回来后按顺序处理：
   - 订单库的从库一律重建（切换手册第三节）。删 PVC 要先问主人，而且要在 uncordon 之前定。
   - Redis 的 AOF 尾部可能补零，起不来：见 [redis-down.md](redis-down.md)。
   - cdc 的位点可能续不上：见 [cdc.md](cdc.md)。
   - 入口 Envoy 的替身可能落在 k3s-server 上：见 [ingress-placement.md](ingress-placement.md)。
   - 缓存集群的主库要切回三个节点各一个：`scripts/cluster/redis-cache-pairing.sh check`。

## 怎么确认恢复了

```sh
KUBECONFIG=~/.kube/oppenheimer.yaml kubectl get nodes
KUBECONFIG=~/.kube/oppenheimer.yaml kubectl get pods -A | grep -v Running | grep -v Completed
scripts/cluster/monitoring.sh promql 'kube_node_status_condition{condition="Ready",status="true"}'
scripts/cluster/redis-cache-pairing.sh check
```

三个节点的序列都是 1，没有 Pending 和 Terminating 的 Pod，`MySQLDown`、`RedisDown`、`KafkaBrokerMissing` 都结束。

## 怎么人为触发它

K5 实验的做法：

```sh
scripts/cluster/on-host.sh vm.sh poweroff <名字>
```

这是强制断电，等于拔电源。故障注入要先登记到阶段计划并拿到主人对具体做法的同意。节点回来之后按上面第 4 条处理。只想验证规则：把 `for` 临时改短，响了再改回来。

## 历史

- 2026-12-02 的 K5：工作节点 k3s-agent-1 强制断电 15 分钟。节点断电后约 53 秒变成 NotReady。最早响的是 `MeshEndpointEjected`（1 分 18 秒）、`MySQLSemiSyncFellBack`（1 分 26 秒）、`MySQLDown`（2 分 25 秒），`TargetDown` 要 10 分 53 秒。自带的 `KubeNodeNotReady`（`for: 15m`）刚好没够着，没有一条告警直接说节点没了。据此把 `KubeNodeNotReady` 从 15 分钟改成 2 分钟。
