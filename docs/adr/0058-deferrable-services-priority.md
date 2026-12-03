# ADR-0058：gateway、order、inventory 的优先级略高、不抢占，节点装不下时先调度下单路径

- 状态：已采纳（2026-12-02 主人定的：“给 gateway、order 一个更高的优先级”；当天先做成了“把另外三个调低”，同一天晚些时候主人同意换成现在的做法，经过见“原来的做法”）
- 日期：2026-12-02

## 背景

2026-12-02 的节点断电实验（阶段 4 的 K5b）：`k3s-agent-2` 不在的 15 分钟里，被驱逐的五个服务的替身要在 `k3s-agent-1` 上重建。那里 CPU 的 requests 只剩约 1.7 核。含边车的 requests 是 gateway 1100m、order 950m、inventory 700m、payment 和 orderindex 各约 250m。调度器先放下了三个小的，剩下的位置放不下 gateway 和 order，报 `Insufficient cpu`。

五个服务都没有 `priorityClassName`，优先级都是 0，调度器不分先后。结果是下单的入口和下单本身在节点不在期间只有一个副本，位置被商家列表和支付占着。

## 决定

新建一个优先级类 `service-order-path`，值是 100，`preemptionPolicy: Never`，给 gateway、order、inventory。payment、orderindex、cdc 不写，是默认的 0。

- 调度器按优先级从高到低排队：下单同步路径上的三个先挑位置。`preemptionPolicy: Never` 不影响排队的先后。
- 位置不够时它们只排队等，不赶走任何 Pod。
- 0 优先级的 Pod（另外三个服务、入口 Envoy、istiod、KEDA）抢占不了它们：抢占只对优先级更低的。能抢占业务服务的仍然只有中间件（`middleware`，1000000）。

inventory 和 gateway、order 一级：下单的落库要调它的 `Reserve`，它不在时两个库的下单都被拒。

三个留在 0 的服务晚回来的后果都是可以补的：支付晚一点，订单停在待支付，回来之后照常支付（15 分钟的支付超时内）；商家列表读到旧的；索引晚同步，cdc 重启后从位点追上。

## 原来的做法，为什么换

当天先上线的是反过来的：一个负的类 `service-deferrable`（-100）给 payment、orderindex、cdc，gateway、order、inventory 留在 0，用默认的抢占策略。当时不调高前三个的理由是入口 Envoy、istiod、KEDA 也是 0，调高之后它们会成为被抢占的对象。

这个理由只在“允许抢占”时成立，而抢占本身是问题所在：

- **抢占一次也没有发生过，也没有验过。** K8、K9 两次节点断电里 `k3s-agent-1` 的 CPU requests 都到了九成以上，调度器判断赶走低优先级的也放不下（`Preemption is not helpful`）。起作用的一直只有排队的先后。
- **它的风险落在平时。** 节点再紧一点时，gateway 或 order 的一次普通滚动发布多出来的那个 Pod 放不下，就会赶走一个 -100 的 Pod。cdc 只有一个副本，被赶走时索引同步停到它在别处起来为止；payment、orderindex 可能被赶走仅剩的那个副本。
- **别人的 Pod 也能抢。** -100 比所有默认优先级的 Pod 都低，入口 Envoy、istiod、KEDA 或者任何一个没写优先级的 Job 放不下时，都可以赶走这三个服务。

换成“前三个略高、不抢占”之后，排队的先后和原来一样，业务服务之间、别人的 chart 和业务服务之间都不再有抢占。

## 放弃了什么、后果

- **容量没有变。** 这个决定只管“先放谁”。一个节点装不下全部服务这件事靠降 requests（ADR-0061）或者加节点。
- **放不下就是放不下。** gateway、order、inventory 的替身在节点满的时候一直 Pending，不会靠挤走 payment 腾位置。K8、K9 里本来也没有挤成过；ADR-0061 之后一个工作节点放得下另一个节点的全部副本（K9 里 66 秒全部起来）。
- **节点内存紧张时的驱逐顺序变了一点。** kubelet 在用量超过 requests 的 Pod 里先驱逐优先级低的。原来 payment、orderindex、cdc（-100）排在入口 Envoy、istiod（0）前面；现在它们同级，先后看各自超出 requests 多少。gateway、order、inventory 仍然排在它们后面。
- **中间件抢占时挑谁也变了一点。** 中间件的 Pod 放不下时先赶优先级最低的。原来最低的是那三个服务，现在是所有 0 优先级的 Pod，入口 Envoy 和 istiod 也在里面。中间件的抢占同样没有发生过。
- 用值 0 加 `Never` 给前三个、后三个留在 -100 可以避开上面两条，但后三个仍然低于所有默认优先级的 Pod，别人的 Pod 照样能赶走它们，所以没有选。

## 验证

`services.sh render` 核对过：gateway、order、inventory 的 Pod 模板带 `priorityClassName: service-order-path`，payment、orderindex、cdc 没有。上线后的核对见阶段 4 计划文件 K9 之后的“优先级换一种做法”一条。抢占不会发生这一点靠的是 Kubernetes 对 `preemptionPolicy: Never` 的定义，没有专门造一次放不下的场面来验。
