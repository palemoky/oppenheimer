# Tempo

覆盖的告警：`TempoBlocklistPollFailing`（warning）

## 这条告警在说什么

Tempo（命名空间 `monitoring`，`tempo-0`，单体模式，块放在本地卷的 `/var/tempo/traces`）每 5 分钟把后端的块读一遍，建出块列表。查询、压缩、过期清理都只认这份列表。

- `TempoBlocklistPollFailing`：`tempodb_blocklist_tenant_index_errors_total` 在 15 分钟内有增长，`for: 15m`。也就是连着半小时每次轮询都失败。Tempo 的日志里是 `failed to poll or create index for tenant`。

出处：2026-12-06 的停电（下面“历史”）。规则在 `deploy/cluster/monitoring/rules/middleware.yaml` 的 `middleware.otel` 组。

## 影响

- **已经落盘的链路搜不到，按 trace id 也取不到**：只剩 live-store 里最近十几分钟的。搜索不报错，只是返回空，所以很容易当成“没有这样的链路”。
- 压缩和过期清理停了（日志里 `received empty tenant`），块只增不减，卷会一直涨（保留期 72 小时不再起作用）。
- 写入不受影响，链路没有丢：块列表恢复之后这段时间的链路都能搜到。服务、指标、日志都不受影响。
- 诊断 Agent 的 `tempo_search`、`tempo_trace` 同样只看得到最近十几分钟。

## 先看什么

1. 是不是还在失败、错误是什么：

   ```
   scripts/cluster/monitoring.sh promql 'increase(tempodb_blocklist_tenant_index_errors_total[15m])'
   scripts/cluster/monitoring.sh promql 'tempodb_blocklist_length'
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n monitoring logs tempo-0 --since=15m | rg 'poller|failed to poll'
   ```
   `tempodb_blocklist_length` 没有序列就是列表是空的（平时约 120）。
2. Tempo 最近有没有非正常重启（停电、OOMKilled、节点重启）：

   ```
   KUBECONFIG=~/.kube/oppenheimer.yaml kubectl -n monitoring describe pod tempo-0 | rg -A8 'Last State'
   ```
3. 卷还有没有空间（盘满了也会写出空文件）：`scripts/cluster/monitoring.sh promql 'kubelet_volume_stats_available_bytes{persistentvolumeclaim="storage-tempo-0"}'`。

## 常见的原因和各自的处理

1. **一个损坏的块**（错误是 `failed reading unknown blocks: unexpected end of JSON input`）：非正常关机时写到一半，`meta.json` 是空的或者不完整。一个坏块会让整个租户的轮询失败。处理是把它挪出 `traces/`（不删，留着对照）。容器里没有 shell，到节点上做（卷的路径用 `kubectl get pv` 查 `storage-tempo-0` 对应的那个）：

   ```
   ssh ubuntu@192.168.50.40
   cd /var/lib/rancher/k3s/storage/<pvc-..._monitoring_storage-tempo-0>/traces/single-tenant
   # meta.json 是空的、或者两个 meta 都没有的块
   for d in */; do [ -s "$d/meta.json" ] || [ -s "$d/meta.compacted.json" ] || echo "$d"; done
   sudo mkdir -p ../../broken-<日期> && sudo chown 10001:10001 ../../broken-<日期>
   sudo mv <块的目录> ../../broken-<日期>/
   ```
   挪之前看一眼这个块的文件：全是 0 字节就没有数据可丢；有内容的块先问主人。不用重启 Tempo，等下一次轮询（最多 5 分钟）。
2. **卷满了**：先腾空间（[node-disk.md](node-disk.md)），再按第 1 条找写坏的块。
3. **Tempo 刚重启**：偶尔失败一次会自己好，告警要连着半小时才响，响了就不是这种。

## 怎么确认恢复了

- 日志里出现 `writing tenant index`（带 `metas=` 的个数）和 `blocklist poll complete`，没有 `failed to poll`。
- `tempodb_blocklist_length` 有值；之后几个小时里它随着压缩和过期清理降回平时的水平（约 120）。
- 搜一段一小时以前的时间有结果（先 `kubectl -n monitoring port-forward svc/tempo 13200:3200`）：

  ```
  curl -sG localhost:13200/api/search --data-urlencode 'q={ }' --data-urlencode "start=$(($(date +%s)-3900))" --data-urlencode "end=$(($(date +%s)-3600))" --data-urlencode limit=2
  ```
- 告警在 15 分钟的窗口滚过去之后恢复。

## 怎么人为触发它

没有做过。可以的做法：在 `traces/single-tenant/` 下建一个新的 UUID 目录、里面放一个空的 `meta.json`，等三次轮询；验完把目录删掉。会让这半小时里落盘的链路暂时搜不到，不丢数据。

## 历史

- **2026-12-06 07:10 UTC 停电**：Tempo 正在写的块 `2d460fa0-95ca-4f67-8730-d8700e3b6cf4` 留下四个 0 字节的文件。08:24 开机后每次轮询都失败，当时没有这条告警，12-06 23:50 UTC 摸 Tempo 的搜索接口时才发现（一小时前的链路全是空的），前后约 15.5 小时；块目录从平时约 120 个涨到 1983 个。12-07 00:03 UTC 把空块挪到卷里的 `broken-20261206/`，00:04 的轮询成功（`metas=1694 compactedMetas=296`），1、6、10 小时前的链路都搜得到了。这条告警是之后加的。
