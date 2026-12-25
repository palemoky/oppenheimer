package rider_test

import (
	"sync"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
)

// locate 读一名骑手的位置，出错就让测试失败。
func (f *fixture) locate(city int32, id int64) (geo.Point, time.Time, bool) {
	f.t.Helper()
	pos, at, online, err := f.idx.Locate(f.t.Context(), city, id)
	if err != nil {
		f.t.Fatalf("Locate(rider %d): %v", id, err)
	}
	return pos, at, online
}

func TestLocateReturnsTheLatestReport(t *testing.T) {
	f := newFixture(t)
	if _, _, online := f.locate(1, 7); online {
		t.Fatal("a rider who never reported is online")
	}

	first := geo.Offset(center, 300, 0)
	f.report(1, 7, first, 0)
	reportedAt := f.clock.Now()
	pos, at, online := f.locate(1, 7)
	// Redis 把坐标压成 52 位，读回来和上报的差在一米以内。
	if !online || geo.Haversine(first, pos) > 1 || !at.Equal(reportedAt) {
		t.Fatalf("Locate = %v at %v online=%v, want about %v at %v", pos, at, online, first, reportedAt)
	}

	// 再上报一次：位置和时间一起变。
	f.clock.Advance(5 * time.Second)
	second := geo.Offset(center, 100, 50)
	f.report(1, 7, second, 0)
	pos, at, online = f.locate(1, 7)
	if !online || geo.Haversine(second, pos) > 1 || !at.Equal(f.clock.Now()) {
		t.Fatalf("after the second report Locate = %v at %v online=%v, want about %v at %v", pos, at, online, second, f.clock.Now())
	}

	// 别的骑手、别的城市里的同一个号，都查不到他。
	if _, _, online := f.locate(1, 8); online {
		t.Error("another rider is online")
	}
	if _, _, online := f.locate(2, 7); online {
		t.Error("the same rider id is online in another city")
	}
}

// 超过在线的时限没有上报的骑手，后台还没清理掉的时候也不算在线：正确性靠查询时过滤，和 Nearby 一样。
func TestLocateHidesStaleAndOfflineRiders(t *testing.T) {
	f := newFixture(t)
	f.report(1, 7, center, 0)
	f.report(1, 8, center, 0)

	// 正好在界线上的还算在线，过一毫秒就不算。
	f.clock.Advance(rider.DefaultTTL)
	if _, _, online := f.locate(1, 7); !online {
		t.Error("a rider exactly at the TTL is offline")
	}
	f.clock.Advance(time.Millisecond)
	if _, _, online := f.locate(1, 7); online {
		t.Error("a rider past the TTL is still online")
	}
	if n, err := f.idx.Count(t.Context(), 1); err != nil || n != 2 {
		t.Fatalf("Count = %d, %v; the stale riders should still be in the index (not swept yet)", n, err)
	}

	// 重新上报之后又在线；下线之后立刻不在线。
	f.report(1, 8, center, 0)
	if _, _, online := f.locate(1, 8); !online {
		t.Error("a rider who reported again is offline")
	}
	if err := f.idx.SetOffline(t.Context(), 1, 8); err != nil {
		t.Fatal(err)
	}
	if _, _, online := f.locate(1, 8); online {
		t.Error("a rider who went offline is still online")
	}
}

// 位置和上报时间是在一个事务里读的：上报在并发地进行时，读到的两样东西属于同一次上报。
// 每次上报的位置由上报时间决定（往东走，每毫秒一厘米），读到的位置要和读到的时间对得上。
func TestLocatePairsPositionWithItsReportTime(t *testing.T) {
	f := newFixture(t)
	start := f.clock.Now()
	at := func(ts time.Time) geo.Point {
		return geo.Offset(center, float64(ts.Sub(start).Milliseconds())/100, 0)
	}
	const reports = 400

	var wg sync.WaitGroup
	wg.Go(func() {
		for range reports {
			f.clock.Advance(10 * time.Millisecond)
			now := f.clock.Now()
			if _, err := f.idx.Report(t.Context(), 1, 7, at(now), now); err != nil {
				t.Errorf("Report: %v", err)
				return
			}
		}
	})
	for range 4 {
		wg.Go(func() {
			for range reports {
				pos, ts, online, err := f.idx.Locate(t.Context(), 1, 7)
				if err != nil {
					t.Errorf("Locate: %v", err)
					return
				}
				if !online {
					continue // 第一次上报之前
				}
				// 相邻两次上报隔 10 厘米；坐标压缩的误差在几厘米以内（52 位的格子在这个纬度约 0.5 米乘 0.3 米的一半以内）。
				// 读到的位置如果属于另一次上报，至少差 10 厘米的整数倍。
				if d := geo.Haversine(at(ts), pos); d > 0.6 {
					t.Errorf("position %v is %.2f m away from where the report of %v put the rider", pos, d, ts)
					return
				}
			}
		})
	}
	wg.Wait()
}

func (f *fixture) locateMany(city int32, ids ...int64) map[int64]rider.Located {
	f.t.Helper()
	found, err := f.idx.LocateMany(f.t.Context(), city, ids)
	if err != nil {
		f.t.Fatalf("LocateMany(%v): %v", ids, err)
	}
	return found
}

// 一批里在线的、过期的、下线的、从没上报过的混在一起：只有在线的在结果里，每个人对得上自己的位置和时间，
// 而且和逐个 Locate 的答案一样。
func TestLocateManyReturnsOnlyOnlineRiders(t *testing.T) {
	f := newFixture(t)
	if got := f.locateMany(1, 7, 8); len(got) != 0 {
		t.Fatalf("LocateMany on an empty city = %v, want none", got)
	}
	if got := f.locateMany(1); len(got) != 0 {
		t.Fatalf("LocateMany with no riders = %v, want none", got)
	}

	f.report(1, 1, center, 0) // 会过期
	f.clock.Advance(time.Millisecond)
	f.report(1, 2, geo.Offset(center, 200, 0), 0) // 最后正好在界线上
	edge := f.clock.Now()
	f.clock.Advance(rider.DefaultTTL)
	f.report(1, 3, geo.Offset(center, 300, 0), 0)
	f.report(1, 4, center, 0)
	if err := f.idx.SetOffline(t.Context(), 1, 4); err != nil {
		t.Fatal(err)
	}
	f.report(2, 5, center, 0) // 在另一个城市

	// 顺序打乱，还带一个重复的。
	all := []int64{5, 3, 99, 1, 2, 4, 3}
	got := f.locateMany(1, all...)
	want := map[int64]rider.Located{
		2: {Pos: geo.Offset(center, 200, 0), ReportedAt: edge},
		3: {Pos: geo.Offset(center, 300, 0), ReportedAt: f.clock.Now()},
	}
	if len(got) != len(want) {
		t.Errorf("LocateMany = %v, want riders 2 and 3 only", got)
	}
	for id, w := range want {
		if g, ok := got[id]; !ok || geo.Haversine(w.Pos, g.Pos) > 1 || !g.ReportedAt.Equal(w.ReportedAt) {
			t.Errorf("rider %d = %v (found=%v), want about %v", id, g, ok, w)
		}
	}
	for _, id := range all {
		pos, at, online := f.locate(1, id)
		if g, ok := got[id]; ok != online || g.Pos != pos || !g.ReportedAt.Equal(at) {
			t.Errorf("rider %d: LocateMany = %v found=%v, Locate = %v at %v online=%v", id, g, ok, pos, at, online)
		}
	}
}

// 和 TestLocatePairsPositionWithItsReportTime 是同一件事，一次读几名骑手：上报在并发地进行时，
// 每名骑手读到的位置和时间属于同一次上报，也不会串到别人那里。
func TestLocateManyPairsPositionsWithTheirReportTimes(t *testing.T) {
	f := newFixture(t)
	start := f.clock.Now()
	batch := []int64{1, 2, 3}
	// 每名骑手在自己的一条纬线上往东走，每毫秒一厘米；相邻的骑手隔 1 公里。
	at := func(id int64, ts time.Time) geo.Point {
		return geo.Offset(center, float64(ts.Sub(start).Milliseconds())/100, float64(id)*1000)
	}
	const reports = 400

	var wg sync.WaitGroup
	wg.Go(func() {
		for range reports {
			// 一次走一米：读到的位置如果属于另一次上报，至少差一米，比坐标压缩的误差大。
			f.clock.Advance(100 * time.Millisecond)
			now := f.clock.Now()
			for _, id := range batch {
				if _, err := f.idx.Report(t.Context(), 1, id, at(id, now), now); err != nil {
					t.Errorf("Report: %v", err)
					return
				}
			}
		}
	})
	for range 4 {
		wg.Go(func() {
			for range reports {
				found, err := f.idx.LocateMany(t.Context(), 1, batch)
				if err != nil {
					t.Errorf("LocateMany: %v", err)
					return
				}
				for id, l := range found {
					if d := geo.Haversine(at(id, l.ReportedAt), l.Pos); d > 0.6 {
						t.Errorf("rider %d: position %v is %.2f m away from where the report of %v put him", id, l.Pos, d, l.ReportedAt)
						return
					}
				}
			}
		})
	}
	wg.Wait()
	if got := f.locateMany(1, batch...); len(got) != len(batch) {
		t.Errorf("after the reports LocateMany found %d riders, want %d", len(got), len(batch))
	}
}
