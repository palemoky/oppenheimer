# apiserver 不在了

覆盖的告警：`KubeAPIDown`（critical）

## 这条告警在说什么

`absent(up{job="apiserver"})` 持续 3 分钟：Prometheus 的抓取目标里已经没有 apiserver。表达式和 kube-prometheus-stack 自带的那条一样，自带的 `for` 是 15 分钟，我们在 `deploy/cluster/monitoring/kube-prometheus-stack.yaml` 的 `defaultRules.disabled` 里把它关掉，在 `rules/platform.yaml` 里重写成 3 分钟（已经用 `helm template` 对 chart 93.3.1 核对过，关掉之后渲染结果里没有自带的这一条）。

3 分钟和自带的 `etcdInsufficientMembers`（`for: 3m`）对齐，两条会几乎同时响。这套集群只有一个控制面节点（k3s-server），apiserver 不在就是整个控制面不在，没有别的副本可等。出处：2026-12-01 的 K1 实验，控制面停 10 分钟，自带的 `KubeAPIDown` 只到 pending，没有响。

## 影响

数据面不受影响：已经在跑的请求照常处理（K1 实验里 102.6 万个请求失败 6 个，都是平时就有的原因码）。坏掉的是“变化”：

- `kubectl` 用不了，Pod 挂了没有人把它从端点里摘掉（只剩边车的摘除），不调度，CronJob 不触发。
- envoy-gateway、keda-operator、Strimzi 这几个控制器连不上 apiserver，自己退出并反复重启；apiserver 回来后自己恢复。
- Prometheus 的服务发现停在最后的样子，照常抓已知的 Pod；抓不到的是 apiserver、etcd 和 k3s-server 上的 kubelet。

时限：现在处理。数据面能撑多久取决于这段时间里有没有 Pod 需要被重建或摘除。

## 先看什么

1. 是 apiserver 真的不在，还是只是 Prometheus 抓不到（Prometheus 自己在 k3s-server 上）。从 Mac 上：

   ```sh
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl get --raw /readyz
   ssh ubuntu@192.168.50.40 'sudo systemctl status k3s --no-pager | head -15'
   ```

2. 同时响的告警：`etcdInsufficientMembers`、`NodeRebooted`（server 重启过）、`TargetDown`、`KubeletDown`。server 整个不在时先看 [node-reboot.md](node-reboot.md) 和 [node-memory.md](node-memory.md)。

3. k3s 的日志（kubectl 不可用时只能到节点上看）：

   ```sh
   ssh ubuntu@192.168.50.40 'sudo journalctl -u k3s --since "15 min ago" --no-pager | tail -50'
   ```

## 常见的原因和各自的处理

1. **k3s 服务停了或在重启。** 看 `systemctl status k3s`；停着就 `sudo systemctl start k3s`。正常重启很快（2026-12-01 量到的是 `start` 之后 20 秒内三个节点 Ready），超过 3 分钟才会响这条。
2. **k3s-server 节点本身不应答**（内存耗尽卡死、虚拟机停了）：见 [node-memory.md](node-memory.md) 的“节点已经不应答”一节。强制重启虚拟机是破坏性操作，先问主人。
3. **server 的盘满了，etcd 停了**：见 [node-disk.md](node-disk.md)。
4. **证书过期、配置改坏**：看 k3s 的日志。没有在这套集群上遇到过。

## 怎么确认恢复了

```sh
KUBECONFIG=~/.kube/oppenheimer.yaml kubectl get nodes
scripts/cluster/monitoring.sh promql 'up{job="apiserver"}'
```

apiserver 回来之后三个控制器会自己恢复，K1 实验里恢复之后的一两分钟还多响过 `TargetDown` 和 `KafkaOperatorMetricsMissing`，会自己消。

## 怎么人为触发它

K1 实验的做法：在 k3s-server 上 `sudo systemctl stop k3s`，等 3 分钟多一点，再 `sudo systemctl start k3s`。k3s 的 unit 是 `KillMode=process`，停服务只杀 k3s 自己，容器留着，数据面不受影响。故障注入要先登记到阶段计划并拿到主人对具体做法的同意。只想验证“路是通的”：把规则的 `for` 临时改短、把表达式改成必然成立，响了再改回来。

## 历史

- 2026-12-01 的 K1：控制面停 10 分钟。`etcdInsufficientMembers` 停后 3 分 42 秒响；自带的 `KubeAPIDown`（`for: 15m`）和 `KubeletDown` 只到 pending。据此把 `KubeAPIDown` 改成 3 分钟。`KubeletDown` 没有改（kubelet 不在不等于控制面不在）。
