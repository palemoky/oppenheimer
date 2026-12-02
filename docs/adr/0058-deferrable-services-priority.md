# ADR-0058：payment、orderindex、cdc 的优先级调低，节点装不下时让位给下单路径

- 状态：已采纳（2026-12-02 主人定的：“给 gateway、order 一个更高的优先级”；做成“把另外三个调低”是主会话定的，理由见下）
- 日期：2026-12-02

## 背景

2026-12-02 的节点断电实验（阶段 4 的 K5b）：`k3s-agent-2` 不在的 15 分钟里，被驱逐的五个服务的替身要在 `k3s-agent-1` 上重建。那里 CPU 的 requests 只剩约 1.7 核。含边车的 requests 是 gateway 1100m、order 950m、inventory 700m、payment 和 orderindex 各约 250m。调度器先放下了三个小的，剩下的位置放不下 gateway 和 order，报 `Insufficient cpu`。

五个服务都没有 `priorityClassName`，优先级都是 0，调度器不分先后，也不会为谁抢占。结果是下单的入口和下单本身在节点不在期间只有一个副本，位置被商家列表和支付占着。

## 决定

新建一个优先级类 `service-deferrable`，值是 -100，给 payment、orderindex、cdc。gateway、order、inventory 不写，仍然是 0。

- 调度器按优先级从高到低排队：下单同步路径上的三个先挑位置。
- 位置不够时，它们可以抢占 `service-deferrable` 的 Pod。
- 节点内存紧张时，kubelet 在用量没超过 requests 的 Pod 里也先驱逐优先级低的。

三个被调低的服务晚回来的后果都是可以补的：支付晚一点，订单停在待支付，回来之后照常支付（15 分钟的支付超时内）；商家列表读到旧的；索引晚同步，cdc 重启后从位点追上。

## 为什么不是把 gateway、order 调高

入口的 Envoy、istiod、KEDA 是别人的 chart 装的，优先级也是 0。把 gateway、order 调到 0 以上，它们就都成了可以被抢占的对象。入口的 Envoy 被抢占是丢一个入口副本，比 payment 少一个副本严重得多。要避免就得给那几个 chart 也逐个配优先级，改动面大，漏一个就是隐患。

把三个服务调到 0 以下，能被抢占的只有它们自己，别的都不用动。

## 放弃了什么、后果

- **容量没有变。** K5b 的数：1.7 核里放得下 gateway（1100m），或者 order 加 inventory（1650m），放不下三个。这个改动只决定“先放谁”，一个节点装不下全部服务这件事要靠加节点或者降 requests。
- **平时的发布也可能触发抢占。** 滚动 gateway、order 时多出来的那个 Pod 如果在两个节点上都放不下，会抢占一个 payment、orderindex 或 cdc 的 Pod。现在两个节点的 CPU 余量都放得下一个，没有发生过；节点再满下去就会看到。cdc 只有一个副本，被抢占时索引同步停到它在别处起来为止。
- inventory 留在 0：下单的落库要调它的 `Reserve`，它不在时两个库的下单都被拒。
- **K8（2026-12-02）里没有发生抢占**：gateway 的替身先调度上了，之后 `k3s-agent-1` 的 CPU requests 到 99%，调度器判断把三个低优先级的全赶走也放不下 order 或 inventory（`Preemption is not helpful`），所以谁也没被赶。这个节点的余量只够多放一个 gateway，优先级决定了先放它。抢占本身仍然没有看到过。

## 验证

`services.sh render` 核对过：payment、orderindex、cdc 的 Pod 模板带 `priorityClassName: service-deferrable`，gateway、order、inventory 没有。上线后的核对见阶段 4 计划文件 K5b 下面。
