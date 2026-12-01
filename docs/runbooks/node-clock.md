# 节点时钟偏了或没有同步

覆盖的告警：`NodeClockSkewDetected`（warning）、`NodeClockNotSynchronising`（warning）。两条都是 kube-prometheus-stack 自带的（node-exporter 的 mixin），不在 `rules/` 里重写，这份手册只是补上处理办法。

## 这条告警在说什么

表达式是在 chart 93.3.1 渲染出来的规则里核对过的（`helm template`，values 没有把 node-exporter 的告警关掉）：

- `NodeClockSkewDetected`：`node_timex_offset_seconds` 超过 0.05 秒（正或负），并且偏移还在往同一个方向走（`deriv` 在 5 分钟内同号），持续 10 分钟。
- `NodeClockNotSynchronising`：`node_timex_sync_status` 在 5 分钟内一直是 0，并且 `node_timex_maxerror_seconds` 不小于 16，持续 10 分钟。

两条看的是节点内核的时钟状态（NTP 有没有在校）。**它们照不到“一个进程的时钟被骗了”**（Chaos Mesh 的 TimeChaos 只改一个进程看到的时间，不改内核时钟），也不是副本之间时钟差的直接度量；阈值 0.05 秒也远小于下面第一节说的 1 分钟。节点的 NTP 真的坏了的时候，整个节点一起偏，对业务的表现和骗一个进程一样。

## 影响

时钟偏了在这个系统里的后果（2026-12-01 的实验量到的）：

- **一个 order 副本的时钟往回跳：** 发号器拒绝发号，那个副本的下单失败，直到时钟走回去。这是服务自己防重号的做法，不是 bug；现在是按 500 返回，没有带原因码，也不算降级（待主人定要不要改成带原因码的 503）。
- **副本之间时钟差超过 1 分钟：** 回收任务按“受理时间早于自己的时钟减 1 分钟”判断库存占用是不是孤儿，时钟快的副本会把另一个副本刚受理的订单的库存占用当成孤儿收走，已受理的订单落不了库。实验里 90 秒的偏差下每 10 分钟丢 7 张已受理的订单，偏差更大不会更糟，**偏差小于 1 分钟时一张都不丢**。
- **时钟慢的副本受理的订单：** 支付截止时间提前（截止时间是用受理它的那个副本的时钟算的），用户可支付的时间变短。

所以这两条告警的 0.05 秒阈值比危险线（1 分钟）早得多：响了说明 NTP 出了问题，离业务出事还有距离，但没有人盯着的话会一直漂下去。

时限：当天处理；偏差已经接近或超过 30 秒的当场处理。

## 先看什么

1. 哪个节点、偏了多少、同步状态：

   ```sh
   scripts/cluster/monitoring.sh promql 'node_timex_offset_seconds'
   scripts/cluster/monitoring.sh promql 'node_timex_sync_status'
   scripts/cluster/monitoring.sh promql 'node_timex_maxerror_seconds'
   ```

2. 节点上的实际状态（节点 IP：server 192.168.50.40，agent-1 .41，agent-2 .42，用户 `ubuntu`；Ubuntu 默认用 systemd-timesyncd）：

   ```sh
   ssh ubuntu@192.168.50.41 'timedatectl status; timedatectl timesync-status'
   ```

3. 各副本的时钟差有多大（比节点的偏移更直接）：对比三个节点的 `date +%s`：

   ```sh
   for ip in 40 41 42; do ssh ubuntu@192.168.50.$ip 'date +%s.%N'; done
   ```

## 常见的原因和各自的处理

1. **NTP 服务连不上上游。** 节点要经 R2S 代理出网，NTP 用的是 UDP 123，代理不一定转发。看 `timedatectl timesync-status` 的 `Server`、`Packet count`；`sudo systemctl restart systemd-timesyncd` 之后观察是否同步。
2. **虚拟机暂停或宿主机负载高后时钟跳变。** 三个节点都是同一台宿主机上的 KVM 虚拟机，宿主机卡顿或虚拟机被暂停之后恢复，客户机时钟会落后；timesyncd 会自己追，大偏差时可能要 `sudo systemctl restart systemd-timesyncd`。
3. **有人手工改了时间。** 看 `journalctl -u systemd-timesyncd` 和 shell 历史。
4. **只有一个进程的时钟不对**（TimeChaos 实验）：这两条告警照不到，也不是 NTP 的问题；确认实验是否还在跑，见 `scripts/cluster/chaos.sh`。

时钟偏差大的时候，先别急着把时间一下子拨回去：往回拨会让这个节点上的 order 副本触发“时钟回拨拒绝发号”。先让 timesyncd 慢慢追（它对小偏差是平滑调整），确实要手工校时的话，对 order 的副本先确认它所在的节点，校时之后下单会失败一小会儿，要有准备。

## 怎么确认恢复了

```sh
scripts/cluster/monitoring.sh promql 'abs(node_timex_offset_seconds)'
scripts/cluster/monitoring.sh promql 'node_timex_sync_status'
```

偏移回到 0.05 秒以内，`sync_status` 回到 1，告警在 `for`（10 分钟）之后消。另外看三个节点的 `date +%s.%N` 的差。

## 怎么人为触发它

不要真的改节点时间：会连带触发上面“影响”里的后果。只验证“路是通的”时，把规则的阈值临时改到当前值以下（`node_timex_offset_seconds` 平时在毫秒量级，把 0.05 改成 0.00001），响了再改回来；这条规则是 chart 自带的，改它要走 helm 的 values，通常不值得，**可以直接承认这条链路由 Alertmanager 的通用路由验证过**。要测业务对时钟的反应，用 Chaos Mesh 的 TimeChaos 骗单个进程（阶段 4 的实验，先登记再做）。

## 历史

- 2026-12-01 的时钟实验（TimeChaos）：量到了上面“影响”里的三条后果；当时没有查过节点一级有没有这两条告警，这次核对了：chart 93.3.1 自带，没有被关掉。
