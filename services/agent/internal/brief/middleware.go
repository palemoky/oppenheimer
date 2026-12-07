package brief

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
)

const titleMiddleware = "Middleware"

// maxLagGroups 是消费延迟最多列几个（消费组, topic）。
const maxLagGroups = 6

// 三种中间件各一条查询：一种的 exporter 坏了只缺它那一块。都按实例分行，exporter 自己的标签（job、pod）不要。
var (
	mysqlQuery = union(
		sig{"up", `max by (cluster, instance) (mysql_up)`},
		sig{"ro", `max by (cluster, instance) (mysql_global_variables_read_only)`},
		sig{"lag", `max by (cluster, instance) (mysql_slave_status_seconds_behind_source)`},
		// 只在开了半同步的主库上有意义；从库上这个值一直是 0，列出来只会误导。
		sig{"semi", `max by (cluster, instance) (mysql_global_status_rpl_semi_sync_source_status and on (cluster, instance) mysql_global_variables_rpl_semi_sync_source_enabled == 1)`},
		sig{"conn", `max by (cluster, instance) (mysql_global_status_threads_connected)`},
		sig{"running", `max by (cluster, instance) (mysql_global_status_threads_running)`},
	)
	redisQuery = union(
		sig{"up", `max by (cluster, instance) (redis_up)`},
		sig{"info", `max by (cluster, instance, role, redis_mode) (redis_instance_info)`},
		sig{"clients", `max by (cluster, instance) (redis_connected_clients)`},
		sig{"mem", `max by (cluster, instance) (redis_memory_used_bytes)`},
		sig{"link", `max by (cluster, instance) (redis_master_link_up)`},
	)
	kafkaQuery = union(
		sig{"brokers", `max(kafka_brokers)`},
		sig{"offline", `sum(kafka_controller_kafkacontroller_offlinepartitionscount)`},
		sig{"urp", `sum(kafka_topic_partition_under_replicated_partition)`},
		sig{"lag", `sum by (consumergroup, topic) (kafka_consumergroup_lag)`},
		sig{"members", `sum by (consumergroup) (kafka_consumergroup_members)`},
	)
)

func instanceKey(l map[string]string) string { return l["instance"] }

// kafkaKey：消费延迟按（消费组, topic）分行，成员数按消费组，集群级的几个数键是空串。
func kafkaKey(l map[string]string) string {
	if t, ok := l["topic"]; ok {
		return l["consumergroup"] + "\x00" + t
	}
	return l["consumergroup"]
}

func middlewareSection(ctx context.Context, p *promEnv, now time.Time) loop.BriefSection {
	sec := loop.BriefSection{Title: titleMiddleware}
	times := []time.Time{now, now.Add(-ago30m)}
	var my, rd, kf []snapshot
	var wg sync.WaitGroup
	wg.Go(func() { my = p.query(ctx, mysqlQuery, times, instanceKey) })
	wg.Go(func() { rd = p.query(ctx, redisQuery, times, instanceKey) })
	wg.Go(func() { kf = p.query(ctx, kafkaQuery, times, kafkaKey) })
	wg.Wait()
	var raw []rawPart
	raw = append(raw, snapshotsRaw("mysql", my, times)...)
	raw = append(raw, snapshotsRaw("redis", rd, times)...)
	raw = append(raw, snapshotsRaw("kafka", kf, times)...)
	sec.Raw = joinRaw(raw...)
	if failed, why := allFailed(my, rd, kf); failed {
		sec.Failed = true
		sec.Text = "not retrieved: " + why
		return sec
	}

	var b strings.Builder
	b.WriteString("Each cell is now|30m ago; \"-\" = no data, \"?\" = query failed.\n")
	// 说明和指标名大约 800 字节，Kafka 那一块最多 maxLagGroups 行，大约 700；MySQL 最多拿一半，Redis 用剩下的。
	const footerRoom, kafkaRoom = 800, 700
	writeMySQL(&b, my, (maxSectionBytes-footerRoom-kafkaRoom)/2)
	writeRedis(&b, rd, max(maxSectionBytes-footerRoom-kafkaRoom-b.Len(), 300))
	writeKafka(&b, kf)
	b.WriteString("Not exhaustive: per-service client metrics (db_client_*, kafkax_*) and Redis Cluster, Sentinel and Strimzi metrics exist too.\n")
	b.WriteString("Queries used: mysql_up, mysql_global_variables_read_only, mysql_slave_status_seconds_behind_source, mysql_global_status_rpl_semi_sync_source_status, mysql_global_status_threads_connected, mysql_global_status_threads_running{cluster, instance}; " +
		"redis_up, redis_instance_info{role, redis_mode}, redis_connected_clients, redis_memory_used_bytes, redis_master_link_up{cluster, instance}; " +
		"kafka_brokers, kafka_controller_kafkacontroller_offlinepartitionscount, kafka_topic_partition_under_replicated_partition{topic}, kafka_consumergroup_lag{consumergroup, topic, partition}, kafka_consumergroup_members{consumergroup}.\n")
	sec.Text = b.String()
	return sec
}

// unionKeys 是几个信号在各个时刻出现过的所有行。
func unionKeys(ss []snapshot, sigs ...string) []string {
	m := map[string]bool{}
	for _, s := range ss {
		for _, k := range s.keys(sigs...) {
			m[k] = true
		}
	}
	return slices.Sorted(maps.Keys(m))
}

// writeFailure 写一块整个没查到的原因；返回 true 表示这一块不用再写了。
func writeFailure(b *strings.Builder, what string, ss []snapshot) bool {
	if failed, why := allFailed(ss); failed {
		fmt.Fprintf(b, "%s: not retrieved (%s)\n", what, why)
		return true
	}
	failedColumns(b, what, ss, []string{"now", "30m ago"})
	return false
}

func writeMySQL(b *strings.Builder, ss []snapshot, budget int) {
	if writeFailure(b, "MySQL", ss) {
		return
	}
	b.WriteString("MySQL (role from read_only; semi-sync shown on sources that have it enabled):\n")
	var rows []row
	for _, inst := range unionKeys(ss, "up", "conn") {
		role := "-"
		if ro := firstOK(cells(ss, "ro", inst)); ro.ok {
			role = "source"
			if ro.v == 1 {
				role = "replica"
			}
		}
		up, lag, conn, run := cells(ss, "up", inst), cells(ss, "lag", inst), cells(ss, "conn", inst), cells(ss, "running", inst)
		semi := cells(ss, "semi", inst)
		rows = append(rows, row{
			cols:  []string{inst, role, fmtCells(up, fmtInt), fmtCells(lag, sig3), fmtCells(semi, onOff), fmtCells(conn, fmtInt), fmtCells(run, fmtInt)},
			score: max(change(up)*10, change(lag), change(semi)*10, change(conn), change(run)),
		})
	}
	writeTable(b, []string{"instance", "role", "up", "repl lag s", "semi-sync", "threads conn", "threads running"}, rows, budget)
}

func writeRedis(b *strings.Builder, ss []snapshot, budget int) {
	if writeFailure(b, "Redis", ss) {
		return
	}
	b.WriteString("Redis:\n")
	var rows []row
	for _, inst := range unionKeys(ss, "up", "info") {
		role := "-"
		for _, s := range ss {
			if l, ok := s.labels["info"][inst]; ok {
				role = cmp.Or(l["role"], l["redis_mode"], "-")
				if l["redis_mode"] == "sentinel" {
					role = "sentinel"
				}
				break
			}
		}
		up, clients, mem, link := cells(ss, "up", inst), cells(ss, "clients", inst), cells(ss, "mem", inst), cells(ss, "link", inst)
		rows = append(rows, row{
			cols:  []string{inst, role, fmtCells(up, fmtInt), fmtCells(clients, fmtInt), fmtCells(mem, fmtMiB), fmtCells(link, fmtInt)},
			score: max(change(up)*10, change(clients), change(mem), change(link)*10),
		})
	}
	writeTable(b, []string{"instance", "role", "up", "clients", "mem MiB", "master link"}, rows, budget)
}

func writeKafka(b *strings.Builder, ss []snapshot) {
	if writeFailure(b, "Kafka", ss) {
		return
	}
	fmt.Fprintf(b, "Kafka: brokers %s, offline partitions %s, under-replicated partitions %s\n",
		fmtCells(cells(ss, "brokers", ""), fmtInt), fmtCells(cells(ss, "offline", ""), fmtInt), fmtCells(cells(ss, "urp", ""), fmtInt))
	keys := unionKeys(ss, "lag")
	if len(keys) == 0 {
		b.WriteString("No consumer group lag series.\n")
		return
	}
	// 按现在的积压从大到小，现在没有值的按 30 分钟前的。
	lagOf := func(k string) float64 {
		for _, c := range cells(ss, "lag", k) {
			if c.ok {
				return c.v
			}
		}
		return -1
	}
	slices.SortStableFunc(keys, func(x, y string) int { return cmp.Compare(lagOf(y), lagOf(x)) })
	fmt.Fprintf(b, "Consumer lag (messages), largest %d of %d consumer group/topic pairs; members = consumers in the group:\n", min(maxLagGroups, len(keys)), len(keys))
	var rows []row
	for _, k := range keys[:min(maxLagGroups, len(keys))] {
		group, topic, _ := strings.Cut(k, "\x00")
		rows = append(rows, row{cols: []string{group, topic, fmtCells(cells(ss, "lag", k), fmtInt), fmtCells(cells(ss, "members", group), fmtInt)}})
	}
	writeTable(b, []string{"group", "topic", "lag", "members"}, rows, 1<<20)
}

// firstOK 返回第一个有值的格子（角色这种不太变的，现在没有就看 30 分钟前的）。
func firstOK(cs []cell) cell {
	for _, c := range cs {
		if c.ok {
			return c
		}
	}
	return cell{}
}

func onOff(v float64) string {
	if v == 1 {
		return "on"
	}
	return "OFF"
}
