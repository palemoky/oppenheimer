# ADR-0051：kubelet 的内存驱逐线从 200Mi 提到硬线 1Gi、软线 2Gi

- 状态：已采纳（2026-12-01 主人说“驱逐线调一下”，数值是主会话定的）。2026-12-01 上线了；当天重做实验后软线又改了一次（见“重做 K3 之后改的”），改后的软线当天第三轮实验验过：每秒 8 MB 的增长下，过线约 100 秒后驱逐，那时 `MemAvailable` 还有约 2.3 GB，离卡死点约 1.3 GB（计划文件 K3 的“第三轮的结果”）
- 日期：2026-12-01

## 背景

2a 搭集群时三个节点的 kubelet 只有硬驱逐线 `memory.available<200Mi`，没有软驱逐。2026-12-01 阶段 4 的 K3（节点内存压力）里，一个不设 requests 的 Pod 在 `k3s-agent-1` 上持续吃内存，预期是 kubelet 把它驱逐掉。实际：

- 节点（14 GiB，没有 swap）“可用”的 7.9 GB 里真正空闲的只有 0.4 GB，其余 7.4 GB 是页缓存。
- 页缓存被挤到剩约 1 GB 时节点不再应答（负载 88）：剩下的是正在用的文件页，回收它们就是反复换出、缺页读回。
- 这时 kubelet 算的 `memory.available` 还有 1 GB 以上，到不了 200Mi；内核因为还回收得动一点，也不触发 OOM。kubelet 自己也卡住，一个 Pod 都没有驱逐。
- 节点 NotReady 五分钟后，上面所有的 Pod 被控制面删除重建，下单停了约 6 分半。数据没有丢。

经过在 `docs/plan/phase-4-chaos.md` 的 K3。

## 决定

三个节点（`deploy/cluster/k3s/server.yaml`、`agent.yaml`）：

- `eviction-hard=memory.available<1Gi`（磁盘的两项不变）
- `eviction-soft=memory.available<2Gi`，`eviction-soft-grace-period=memory.available=1m30s`，`eviction-max-pod-grace-period=30`

数值的来由：这次节点是在 kubelet 的可用内存 1.0 到 1.4 GB 之间卡死的，硬线要在那之上或者贴着它；软线再高 1 GB，给“慢慢涨”的情形（泄漏）留出优雅驱逐的时间。

## 代价和没有解决的

- **硬线从可分配内存里扣**：每个节点的可分配内存少了 824Mi。`k3s-agent-2` 的内存 requests 从 91% 变成 97%（11992Mi / 12247Mi），只剩约 250Mi 能再调度。上线前把 cdc、istiod、KEDA 挪回了 `k3s-agent-1`，否则 kubelet 重启后重新接纳 Pod 时装不下。软线不扣。
- **线画在哪都是近似**：kubelet 的 `memory.available` 是容量减工作集，工作集里包括活跃的页缓存；节点什么时候开始卡，取决于页缓存里有多少是真的在用的，这个量随负载变。1Gi 是按一次观察定的。
- **挡不住涨得快的**：kubelet 每 10 秒看一次。几秒钟里吃掉几个 GB 的进程会越过两条线直接到卡死；那种情形靠的是容器自己的内存 limit（集群里所有业务和中间件的 Pod 都有），这次的 Pod 是故意不设的。
- 没有加节点可用内存的告警（单独的事，等主人定）。

## 没有选的

- **只调 `system-reserved`、`kube-reserved`**：它们管的是可分配量，不触发驱逐，解决不了“到线之前先卡死”。
- **按 PSI（内存压力停顿）驱逐**：更对症（直接量“卡在回收里”），kubelet 这一版对它的支持没有查证，没有用。
- **给节点加 swap**：能把卡死变成变慢，但 Kubernetes 对 swap 的支持和 MySQL、Redis 在 swap 下的表现都是另一个题目。

## 重做 K3 之后改的（2026-12-01 当天）

用慢慢涨的办法重做了两次（经过在计划文件 K3 的“重做的结果”）：

- 每秒 4 MB：软线起了作用，kubelet 驱逐了吃内存的 Pod，节点全程正常。
- 每秒 13 MB：节点又卡死了。量到卡死点是节点的 `MemAvailable` 约 1.0 GB（文件页剩约 0.9 GB），那时 kubelet 算的可用内存约 1.4Gi。它是一道悬崖：`MemAvailable` 1.26 GB 时还一切正常。

所以上面的两个数都不对：**硬线 1Gi 在悬崖下面，到不了**；软线 2Gi、90 秒离悬崖只有 0.6 GB，挡不住每秒 7 MB 以上的增长。当天改成：

- `eviction-soft=memory.available<2500Mi`，`eviction-soft-grace-period=memory.available=30s`：离悬崖约 1.1 GB，挡得住每秒三十几 MB 以内的增长。
- 硬线留在 1Gi 没有动：要让它有用得提到 1.5Gi 以上，可分配内存要再扣 500Mi 以上，`k3s-agent-2` 的 requests（97%）装不下。**现在实际只有软线在起作用。** 要硬线有用，先得把 `k3s-agent-2` 上的内存 requests 降下来，或者给节点加内存。

软线带来一个副作用，实测到了：节点被标成 `MemoryPressure` 之后带 5 分钟的 `NoSchedule` 污点（`evictionPressureTransitionPeriod`），这期间卷在这个节点上的有状态 Pod 如果被删了，重建时调度不上去。第二次事故里订单库 0 的主库因此多等了 5 分钟。

新的数**没有重验**。

## 什么时候重新看

重做 K3（用慢慢涨的办法）之后，按量到的“kubelet 在可用内存多少时动手、节点那时还应不应答”改数值；节点规格变了也要重算。
