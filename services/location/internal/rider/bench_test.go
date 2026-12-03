package rider_test

import (
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/location/internal/gen"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
)

// 位置上报的基准（设计文档 10a 第 6 节）。数据是生成器的 5 万名骑手，分在 3 个城市。
//
// 跑法（对着 redis-geo，不是开着 AOF 的那个 redis）：
//
//	cd services/location && OPPENHEIMER_TEST_REDIS_ADDR=127.0.0.1:6381 go test -run '^$' -bench . ./internal/rider/

// benchRiders 生成全量的骑手并各上报一次，返回骑手和索引。
func benchRiders(b *testing.B) ([]gen.Rider, *rider.Index, func(name string) int64) {
	b.Helper()
	rdb, prefix := testredis.New(b)
	idx := rider.New(rdb, rider.Config{Prefix: prefix})
	g, err := gen.New(gen.Default())
	if err != nil {
		b.Fatal(err)
	}
	riders := slices.Collect(g.Riders())
	now := time.Now()
	var wg sync.WaitGroup
	for part := range slices.Chunk(riders, len(riders)/16+1) {
		wg.Go(func() {
			for _, r := range part {
				if _, err := idx.Report(b.Context(), r.CityID, r.ID, r.Pos, now); err != nil {
					b.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	memory := func(name string) int64 {
		var total int64
		for _, c := range g.Config().Cities {
			n, err := rdb.MemoryUsage(b.Context(), prefix+"rider:"+name+":{"+strconv.Itoa(int(c.ID))+"}", 0).Result()
			if err != nil {
				b.Fatal(err)
			}
			total += n
		}
		return total
	}
	return riders, idx, memory
}

// percentiles 报告一批耗时的 p50 和 p99。
func percentiles(b *testing.B, samples []time.Duration) {
	b.Helper()
	if len(samples) == 0 {
		return
	}
	slices.Sort(samples)
	b.ReportMetric(float64(samples[len(samples)/2].Microseconds()), "p50-µs")
	b.ReportMetric(float64(samples[len(samples)*99/100].Microseconds()), "p99-µs")
}

// BenchmarkReport 量上报的吞吐和延迟：很多个并发的调用方（位置上报的接入层有很多连接）不停地上报。
// 每名骑手每次往前挪一点，时间戳递增，所以每一次都是生效的写入（GEOADD 加 ZADD），不是被丢掉的那种。
func BenchmarkReport(b *testing.B) {
	riders, idx, memory := benchRiders(b)
	b.ReportMetric(float64(memory("geo"))/(1<<20), "geo-MB")
	b.ReportMetric(float64(memory("seen"))/(1<<20), "seen-MB")

	var next atomic.Int64
	var mu sync.Mutex
	var all []time.Duration
	// 64 个并发：连接池默认 32 个连接的两倍，Redis 是单线程的，再多也只是排队。
	b.SetParallelism(8)
	start := time.Now()
	b.RunParallel(func(pb *testing.PB) {
		var samples []time.Duration
		for pb.Next() {
			n := next.Add(1)
			r := riders[int(n)%len(riders)]
			round := n / int64(len(riders))
			pos := geo.Offset(r.Pos, float64(round%50)*10, float64(round%30)*10)
			t0 := time.Now()
			// 时间戳用序号拉开：同一名骑手相邻两次差 1 毫秒以上，不会因为时间戳相同被丢掉。
			if _, err := idx.Report(b.Context(), r.CityID, r.ID, pos, t0.Add(time.Duration(round)*time.Millisecond)); err != nil {
				b.Error(err)
				return
			}
			samples = append(samples, time.Since(t0))
		}
		mu.Lock()
		all = append(all, samples...)
		mu.Unlock()
	})
	b.ReportMetric(float64(len(all))/time.Since(start).Seconds(), "reports/s")
	percentiles(b, all)
}

// BenchmarkNearbyUnderReportLoad 量查附近骑手的延迟，同时后台按每秒 1 万次上报（5 万名骑手每 5 秒一次）。
func BenchmarkNearbyUnderReportLoad(b *testing.B) {
	riders, idx, _ := benchRiders(b)
	g, err := gen.New(gen.Default())
	if err != nil {
		b.Fatal(err)
	}
	city := g.Config().Cities[0]
	hot := g.Hotspots(city.ID)[0].Center

	// 后台的上报：8 个调用方，每个每 800 微秒一次，合起来每秒 1 万次。
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var reported atomic.Int64
	loadStart := time.Now()
	for w := range 8 {
		wg.Go(func() {
			tick := time.NewTicker(800 * time.Microsecond)
			defer tick.Stop()
			for i := w; ; i += 8 {
				select {
				case <-stop:
					return
				case <-tick.C:
				}
				r := riders[i%len(riders)]
				if _, err := idx.Report(b.Context(), r.CityID, r.ID, geo.Offset(r.Pos, float64(i%40), 0), time.Now()); err != nil {
					b.Error(err)
					return
				}
				reported.Add(1)
			}
		})
	}
	defer func() {
		close(stop)
		wg.Wait()
	}()

	for _, radius := range []float64{500, 3000, 10000} {
		for _, where := range []struct {
			name string
			p    geo.Point
		}{{"hotspot", hot}, {"suburb", geo.Offset(city.Center, 14000, 12000)}} {
			b.Run(where.name+"/"+strconv.Itoa(int(radius))+"m", func(b *testing.B) {
				var samples []time.Duration
				hits := 0
				i := 0
				for b.Loop() {
					// 查询点在附近几百米里挪动，不是每次都查同一个点。
					q := geo.Offset(where.p, float64(i%20)*30, float64(i%13)*40)
					i++
					t0 := time.Now()
					res, err := idx.Nearby(b.Context(), city.ID, q, radius, 20)
					if err != nil {
						b.Fatal(err)
					}
					samples = append(samples, time.Since(t0))
					hits += len(res)
				}
				percentiles(b, samples)
				b.ReportMetric(float64(hits)/float64(len(samples)), "hits/op")
				b.ReportMetric(float64(reported.Load())/time.Since(loadStart).Seconds(), "bg-reports/s")
			})
		}
	}
}
