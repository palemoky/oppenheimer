# 节点可用内存低

覆盖的告警：`NodeMemoryAvailableCritical`（critical）、`NodeMemoryAvailableLow`（warning）

## 这条告警在说什么

两条都看 node-exporter 的 `node_memory_MemAvailable_bytes`（内核估的“不用换出就能腾出来的内存”，页缓存里能回收的部分算在里面），按节点（`instance`）各算各的：

- `NodeMemoryAvailableLow`：低于 2.5 GiB，持续 2 分钟。
- `NodeMemoryAvailableCritical`：低于 1.5 GiB，持续 30 秒。它在响时 Alertmanager 抑制同一节点的 `NodeMemoryAvailableLow`。

两个数的来由：2026-12-01 的节点内存实验里，一个节点在 `MemAvailable` 降到约 1.0 GB 时突然卡死。节点没有 swap，剩下的几乎全是正在用的文件页（回收不掉，又被反复读回来），系统在抖动里停住，之前没有任何告警。1.5 GiB 离卡死点还有约 0.5 GB 的余量；2.5 GiB 再早一步。kubelet 的软驱逐线是 `memory.available` 低于 2500Mi 持续 30 秒（ADR-0051），但它自己算的可用内存比 `MemAvailable` 高约 0.4 GB，所以 kubelet 开始计时的时候 `MemAvailable` 大约在 2.1 GiB：warning 在它之前响，critical 在驱逐线之后，也就是驱逐没来得及或没起作用的时候。硬驱逐线（1Gi）在卡死点以下，指望不上。节点被 kubelet 标成 `MemoryPressure` 之后带 5 分钟不可调度的污点，这期间卷在这个节点上的有状态 Pod 如果被删了，重建时调度不上去。每台节点 14 GiB，没有 swap，三台用同样的阈值。

## 影响

warning：还有时间，但已经没有余量。critical：随时可能卡死。卡死的节点不应答 ssh 和 kubectl，上面的 Pod 全部不可用，node-exporter 也答不了，所以最后一个样本之后告警会因为数据消失而结束（节点不在的告警：`KubeNodeNotReady` 约 3 分钟后响，见 [node-down.md](node-down.md)；`TargetDown` 要等 10 分钟以上）。如果是 agent，MySQL 或 Kafka 的 broker 跟着掉，订单落库停住；如果是 k3s-server，控制面不在，见 [kube-api-down.md](kube-api-down.md)。

时限：warning 当场看；critical 现在就处理，三十秒不会等你。

## 先看什么

1. 哪个节点、剩多少、涨得多快：

   ```sh
   scripts/cluster/monitoring.sh promql 'node_memory_MemAvailable_bytes / 1024^3'
   scripts/cluster/monitoring.sh promql 'deriv(node_memory_MemAvailable_bytes[5m]) / 1024^2'
   ```

   第二条是每秒变化多少 MiB，负数是在减少。

2. 是哪个 Pod 在涨（先看这个）：

   ```sh
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl top pods -A --sort-by=memory | head -15
   ```

3. 节点的内存构成：`MemFree`、`Cached`、`Shmem`（tmpfs 和共享内存算在 `Cached` 里，但回收不掉，所以 `Cached` 高不代表能腾出来）：

   ```sh
   ssh ubuntu@192.168.50.41 'grep -E "MemTotal|MemFree|MemAvailable|^Cached|Shmem:|Active\(file\)|Inactive\(file\)|AnonPages" /proc/meminfo'
   ```

   节点 IP：server 192.168.50.40，agent-1 .41，agent-2 .42。`AnonPages` 高是进程的堆在涨；`Shmem` 高是 emptyDir（`medium: Memory`）或共享内存；`Active(file)` 高而 `Inactive(file)` 很低是文件页都在活跃使用，这正是卡死前的样子。

4. 同时响的告警：`ContainerMemoryNearLimit`、`ContainerOOMKilled`、`NodeRebooted`，见 [container-memory.md](container-memory.md)。

## 常见的原因和各自的处理

1. **某个 Pod 的内存涨上去了**（泄漏、突发的大查询、没有 limit 的容器）：止血是删掉或重启那个 Pod。

   ```sh
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n <命名空间> delete pod <pod>
   ```

   有状态的（MySQL、Kafka、Redis）先确认它的副本和复制状态，不要两个一起删。然后查它为什么涨、limit 是不是缺了。
2. **文件页占满**：备份写 NFS、大文件读写让页缓存涨；页缓存本身回收得掉，真正的问题是 `Shmem` 或匿名页占了大头、留给文件页的太少。看第 3 步的构成。
3. **requests 超订**：自带的 `KubeMemoryOvercommit` 已关掉，3b 把 requests 配在节点的九成上下，所以这套集群本来就没有余量，一个 Pod 涨起来很快顶到头。
4. **节点已经不应答**：从 Mac 上 ssh 不进去、kubectl 看这个节点 NotReady。从宿主机（`HOST_SSH`，见 `scripts/cluster/cluster.env`）用 QEMU guest agent 在虚拟机里执行命令，比如 `virsh qemu-agent-command <虚拟机名> '{"execute":"guest-exec","arguments":{"path":"/bin/ps","arg":["aux","--sort=-rss"],"capture-output":true}}'`，再用 `guest-exec-status` 取输出，找出占内存的进程。2026-12-01 节点卡死、ssh 进不去的时候这条路是通的（用它删掉了占内存的文件，几秒钟后节点恢复）；杀进程同理。注意内存盘（`emptyDir` 的 `medium: Memory`、`/dev/shm`）里的文件占的内存，进程死了也不放，要删文件。agent 自己也卡住时连这一步都做不了，最后的办法是强制重启虚拟机。**强制重启（`virsh destroy` 加 `start`，或 `scripts/cluster/vm.sh poweroff`）等于拔电源，是破坏性操作：从库的刷盘是放松的，掉电之后从库要重建（ADR-0032）。先问主人。**

## 怎么确认恢复了

```sh
scripts/cluster/monitoring.sh promql 'node_memory_MemAvailable_bytes / 1024^3'
```

三个节点都回到 2.5 以上，告警在 `for` 之后消。也要看那个 Pod 回来之后内存没有再涨：`kubectl top pods -A --sort-by=memory` 隔几分钟再看一次。

## 怎么人为触发它

2026-12-01 的实验做法：在一个节点上起一个吃内存的 Pod（或者 `stress-ng`），让 `MemAvailable` 往下走。**不要走到 1.0 GB：那是卡死点，节点会不应答，要从宿主机强制重启。**只验证“路是通的”：把规则的阈值临时改到当前值以上（比如把 `2.5 * 1024^3` 改成 `20 * 1024^3`），响了再改回来。动手前要先登记到阶段计划并拿到主人的同意。

## 历史

- 2026-12-01 的节点内存实验：一个节点在 `MemAvailable` 降到约 1.0 GB 时卡死，没有任何告警。据此加了这两条。
