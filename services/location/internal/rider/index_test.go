package rider_test

import (
	"cmp"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
)

var center = geo.Point{Lat: 31.23, Lng: 121.47}

// clock 是测试用的时钟，可以拨。
type clock struct{ ms atomic.Int64 }

func newClock() *clock {
	c := &clock{}
	c.ms.Store(time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC).UnixMilli())
	return c
}
func (c *clock) Now() time.Time          { return time.UnixMilli(c.ms.Load()) }
func (c *clock) Advance(d time.Duration) { c.ms.Add(d.Milliseconds()) }

type fixture struct {
	t      *testing.T
	rdb    redis.UniversalClient
	prefix string
	clock  *clock
	idx    *rider.Index
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	rdb, prefix := testredis.New(t)
	c := newClock()
	return &fixture{t: t, rdb: rdb, prefix: prefix, clock: c, idx: rider.New(rdb, rider.Config{Prefix: prefix, Now: c.Now})}
}

// report 上报一次，上报时间是时钟的当前时间加 offset。
func (f *fixture) report(city int32, id int64, pos geo.Point, offset time.Duration) bool {
	f.t.Helper()
	res, err := f.idx.Report(f.t.Context(), city, id, pos, f.clock.Now().Add(offset))
	ok := res.Accepted
	if err != nil {
		f.t.Fatalf("Report(rider %d): %v", id, err)
	}
	return ok
}

func (f *fixture) nearby(city int32, radius float64, limit int) []rider.Hit {
	f.t.Helper()
	hits, err := f.idx.Nearby(f.t.Context(), city, center, radius, limit)
	if err != nil {
		f.t.Fatal(err)
	}
	return hits
}

func ids(hits []rider.Hit) []int64 {
	out := make([]int64, len(hits))
	for i, h := range hits {
		out[i] = h.RiderID
	}
	return out
}

// members 直接读一个城市的两个键，核对它们是不是一致。
func (f *fixture) members(city int32) (geoMembers, seenMembers []string) {
	f.t.Helper()
	tag := "{" + strconv.Itoa(int(city)) + "}"
	var err error
	if geoMembers, err = f.rdb.ZRange(f.t.Context(), f.prefix+"rider:geo:"+tag, 0, -1).Result(); err != nil {
		f.t.Fatal(err)
	}
	if seenMembers, err = f.rdb.ZRange(f.t.Context(), f.prefix+"rider:seen:"+tag, 0, -1).Result(); err != nil {
		f.t.Fatal(err)
	}
	slices.Sort(geoMembers)
	slices.Sort(seenMembers)
	return geoMembers, seenMembers
}

func TestReportAndNearby(t *testing.T) {
	f := newFixture(t)
	// 四名骑手在正东 100、400、900、5000 米。
	for i, east := range []float64{400, 100, 5000, 900} {
		if !f.report(1, int64(i+1), geo.Offset(center, east, 0), 0) {
			t.Fatalf("first report of rider %d was dropped", i+1)
		}
	}
	hits := f.nearby(1, 1000, 10)
	if got, want := ids(hits), []int64{2, 1, 4}; !slices.Equal(got, want) {
		t.Fatalf("within 1 km: %v, want %v (nearest first)", got, want)
	}
	for i, wantDist := range []float64{100, 400, 900} {
		h := hits[i]
		if math.Abs(h.DistanceM-wantDist) > 1 {
			t.Errorf("rider %d: distance %v, want about %v", h.RiderID, h.DistanceM, wantDist)
		}
		if !h.ReportedAt.Equal(f.clock.Now()) {
			t.Errorf("rider %d: reported at %v, want %v", h.RiderID, h.ReportedAt, f.clock.Now())
		}
		// 存进去的坐标被压过，但差不到 1 米。
		if d := geo.Haversine(h.Pos, geo.Offset(center, wantDist, 0)); d > 1 {
			t.Errorf("rider %d: stored position is %v m away from the reported one", h.RiderID, d)
		}
	}
	if got := ids(f.nearby(1, 1000, 2)); !slices.Equal(got, []int64{2, 1}) {
		t.Errorf("limit 2: %v", got)
	}
	if got := ids(f.nearby(1, 10000, 10)); !slices.Equal(got, []int64{2, 1, 4, 3}) {
		t.Errorf("within 10 km: %v", got)
	}
	if got := f.nearby(1, 50, 10); len(got) != 0 {
		t.Errorf("within 50 m: %v, want none", got)
	}
	// 城市之间互不相干。
	if got := f.nearby(2, 10000, 10); len(got) != 0 {
		t.Errorf("another city sees riders of city 1: %v", got)
	}
}

func TestOnlyTheNewestReportCounts(t *testing.T) {
	f := newFixture(t)
	near, far := geo.Offset(center, 100, 0), geo.Offset(center, 800, 0)

	if !f.report(1, 7, near, 0) {
		t.Fatal("first report dropped")
	}
	// 同一个时间戳再来一次（重复）：丢掉。
	if f.report(1, 7, far, 0) {
		t.Error("duplicate timestamp was accepted")
	}
	// 更早的时间戳（乱序）：丢掉，位置不变。
	if f.report(1, 7, far, -3*time.Second) {
		t.Error("older report was accepted")
	}
	if hits := f.nearby(1, 1000, 10); len(hits) != 1 || math.Abs(hits[0].DistanceM-100) > 1 {
		t.Fatalf("after stale reports: %+v, want the rider still 100 m away", hits)
	}
	// 更新的时间戳：位置和时间一起变。
	if !f.report(1, 7, far, 2*time.Second) {
		t.Error("newer report was dropped")
	}
	hits := f.nearby(1, 1000, 10)
	if len(hits) != 1 || math.Abs(hits[0].DistanceM-800) > 1 || !hits[0].ReportedAt.Equal(f.clock.Now().Add(2*time.Second)) {
		t.Fatalf("after a newer report: %+v", hits)
	}
}

func TestReportRejectsBadTimestampsAndLatitudes(t *testing.T) {
	f := newFixture(t)
	pos := geo.Offset(center, 100, 0)

	// 骑手端的时钟快了一分钟：拒绝。要是收下，这个位置一分半钟之内不会过期，之后正常的上报全都比它“旧”。
	_, err := f.idx.Report(t.Context(), 1, 1, pos, f.clock.Now().Add(time.Minute))
	if !errors.Is(err, rider.ErrFutureTimestamp) {
		t.Errorf("one minute in the future: err = %v, want ErrFutureTimestamp", err)
	}
	// 快在允许的范围以内：收下。
	if !f.report(1, 1, pos, rider.DefaultMaxClockSkew-time.Second) {
		t.Error("report within the allowed clock skew was dropped")
	}
	// 比过期时间还早：不是错误，但不生效。
	if f.report(1, 2, pos, -rider.DefaultTTL-time.Second) {
		t.Error("report older than the TTL was accepted")
	}
	if got := ids(f.nearby(1, 1000, 10)); !slices.Equal(got, []int64{1}) {
		t.Errorf("online riders: %v, want only rider 1", got)
	}
	// 恰好在界线上的算在线。
	if !f.report(1, 3, pos, -rider.DefaultTTL) {
		t.Error("report exactly TTL old was dropped")
	}

	for _, lat := range []float64{86, -89.9} {
		if _, err := f.idx.Report(t.Context(), 1, 9, geo.Point{Lat: lat, Lng: 10}, f.clock.Now()); !errors.Is(err, rider.ErrUnsupportedLatitude) {
			t.Errorf("report at latitude %v: err = %v, want ErrUnsupportedLatitude", lat, err)
		}
		if _, err := f.idx.Nearby(t.Context(), 1, geo.Point{Lat: lat, Lng: 10}, 1000, 10); !errors.Is(err, rider.ErrUnsupportedLatitude) {
			t.Errorf("nearby at latitude %v: err = %v, want ErrUnsupportedLatitude", lat, err)
		}
	}
}

func TestRidersExpireWithoutTheSweeper(t *testing.T) {
	f := newFixture(t)
	f.report(1, 1, geo.Offset(center, 100, 0), 0)
	f.clock.Advance(20 * time.Second)
	f.report(1, 2, geo.Offset(center, 200, 0), 0)

	// 又过 15 秒：骑手 1 是 35 秒前上报的，过期了；骑手 2 是 15 秒前。一次清理都没有跑过。
	f.clock.Advance(15 * time.Second)
	if got := ids(f.nearby(1, 1000, 10)); !slices.Equal(got, []int64{2}) {
		t.Fatalf("online riders: %v, want only rider 2", got)
	}
	if n, err := f.idx.Count(t.Context(), 1); err != nil || n != 2 {
		t.Errorf("Count = %d, %v: the expired rider should still be in the key until swept", n, err)
	}
	// 过期的骑手再上报就回来了。
	f.report(1, 1, geo.Offset(center, 100, 0), 0)
	if got := ids(f.nearby(1, 1000, 10)); !slices.Equal(got, []int64{1, 2}) {
		t.Errorf("after reporting again: %v", got)
	}
}

func TestNearbyFillsTheLimitPastExpiredRiders(t *testing.T) {
	// 最近的 40 名骑手都过期了，在线的 5 名在他们外面。要 3 个就得给 3 个在线的：
	// 先取最近的 3 个再过滤的做法在这里会返回空。
	f := newFixture(t)
	for i := range 40 {
		f.report(1, int64(100+i), geo.Offset(center, float64(10+i), 0), 0)
	}
	f.clock.Advance(rider.DefaultTTL + time.Second)
	for i := range 5 {
		f.report(1, int64(i+1), geo.Offset(center, float64(500+100*i), 0), 0)
	}
	if got := ids(f.nearby(1, 2000, 3)); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Errorf("limit 3: %v, want the three nearest live riders", got)
	}
	if got := ids(f.nearby(1, 2000, 10)); !slices.Equal(got, []int64{1, 2, 3, 4, 5}) {
		t.Errorf("limit 10: %v, want all five live riders", got)
	}
	if got := ids(f.nearby(1, 2000, 5)); !slices.Equal(got, []int64{1, 2, 3, 4, 5}) {
		t.Errorf("limit 5: %v", got)
	}
}

func TestSweep(t *testing.T) {
	f := newFixture(t)
	// 超过一批（500）的过期骑手，加上几名在线的。
	const stale = 1234
	for i := range stale {
		f.report(1, int64(1000+i), geo.Offset(center, float64(i%100), float64(i/100)), 0)
	}
	f.report(1, 99, geo.Offset(center, 50, 0), 0)
	f.idx.SetOffline(t.Context(), 1, 99) //nolint:errcheck // 下面查它留下的标记
	f.clock.Advance(rider.DefaultTTL + time.Second)
	for i := range 3 {
		f.report(1, int64(i+1), geo.Offset(center, float64(100*(i+1)), 0), 0)
	}
	// 另一个城市的骑手不归这一次清理管。
	f.report(2, 5000, center, 0)

	removed, err := f.idx.Sweep(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if removed != stale {
		t.Errorf("Sweep removed %d riders, want %d", removed, stale)
	}
	geoMembers, seenMembers := f.members(1)
	if want := []string{"1", "2", "3"}; !slices.Equal(geoMembers, want) || !slices.Equal(seenMembers, want) {
		t.Errorf("after sweep: geo %v, seen %v, want %v in both", geoMembers, seenMembers, want)
	}
	// 过期的下线标记也清掉了。
	if n, err := f.rdb.ZCard(t.Context(), f.prefix+"rider:off:{1}").Result(); err != nil || n != 0 {
		t.Errorf("offline markers left after sweep: %d, %v", n, err)
	}
	if n, err := f.idx.Count(t.Context(), 2); err != nil || n != 1 {
		t.Errorf("city 2 after sweeping city 1: %d riders, %v", n, err)
	}
	// 再清一次什么也不删。
	if removed, err := f.idx.Sweep(t.Context(), 1); err != nil || removed != 0 {
		t.Errorf("second sweep: %d, %v", removed, err)
	}
}

func TestOffline(t *testing.T) {
	f := newFixture(t)
	pos := geo.Offset(center, 100, 0)
	f.report(1, 1, pos, 0)
	f.report(1, 2, geo.Offset(center, 200, 0), 0)

	f.clock.Advance(2 * time.Second)
	if err := f.idx.SetOffline(t.Context(), 1, 1); err != nil {
		t.Fatal(err)
	}
	if got := ids(f.nearby(1, 1000, 10)); !slices.Equal(got, []int64{2}) {
		t.Fatalf("after rider 1 went offline: %v", got)
	}
	geoMembers, seenMembers := f.members(1)
	if want := []string{"2"}; !slices.Equal(geoMembers, want) || !slices.Equal(seenMembers, want) {
		t.Errorf("keys after offline: geo %v, seen %v", geoMembers, seenMembers)
	}

	// 下线之前发出、路上耽搁了的上报现在才到：不能让他回到索引里。
	// 它的时间戳比索引里（已经删掉）的任何记录都新，只有下线标记能挡住它。
	if f.report(1, 1, pos, -time.Second) {
		t.Error("a report sent before going offline brought the rider back")
	}
	// 时间戳恰好等于下线时间的也挡住。
	if f.report(1, 1, pos, 0) {
		t.Error("a report with the offline timestamp brought the rider back")
	}
	if got := ids(f.nearby(1, 1000, 10)); !slices.Equal(got, []int64{2}) {
		t.Fatalf("after late reports: %v", got)
	}

	// 重复下线、给不在线的骑手下线都成功。
	if err := f.idx.SetOffline(t.Context(), 1, 1); err != nil {
		t.Errorf("second offline: %v", err)
	}
	if err := f.idx.SetOffline(t.Context(), 1, 404); err != nil {
		t.Errorf("offline of an unknown rider: %v", err)
	}

	// 重新上线：下线之后发出的上报生效。
	f.clock.Advance(time.Second)
	if !f.report(1, 1, pos, 0) {
		t.Error("a report sent after going offline was dropped")
	}
	if got := ids(f.nearby(1, 1000, 10)); !slices.Equal(got, []int64{1, 2}) {
		t.Errorf("after coming back online: %v", got)
	}
	// 回来之后，再晚到的“下线之前的上报”仍然进不来：它比现在的上报时间旧。
	if f.report(1, 1, geo.Offset(center, 900, 0), -5*time.Second) {
		t.Error("a pre-offline report was accepted after the rider came back")
	}
}

func TestRadiusIsMeasuredWithOurOwnFormula(t *testing.T) {
	// Redis 的地球半径比这里用的大万分之 2.8：5 公里上差 1.4 米。离圆周 1 米以内的骑手，Redis 算是 5000.4 米（圈外），
	// 这里算是 4999 米（圈内）。查询半径不放大的话他会被漏掉。
	f := newFixture(t)
	f.report(1, 1, geo.Offset(center, 0, 4999), 0)  // 圈内，离圆周 1 米
	f.report(1, 2, geo.Offset(center, 0, 5003), 0)  // 圈外 3 米：在放大了的查询半径里，要被收回来
	f.report(1, 3, geo.Offset(center, 0, -4990), 0) // 圈内
	hits := f.nearby(1, 5000, 10)
	got := ids(hits)
	slices.Sort(got)
	if !slices.Equal(got, []int64{1, 3}) {
		t.Errorf("within 5000 m: %v, want riders 1 and 3", got)
	}
	for _, h := range hits {
		if h.DistanceM > 5000 {
			t.Errorf("rider %d returned at %v m", h.RiderID, h.DistanceM)
		}
	}
}

func TestNearbyAgreesWithBruteForce(t *testing.T) {
	f := newFixture(t)
	r := rand.New(rand.NewPCG(11, 11)) //nolint:gosec // 测试数据要可重复
	type riderPos struct {
		id  int64
		pos geo.Point
	}
	riders := make([]riderPos, 3000)
	for i := range riders {
		riders[i] = riderPos{id: int64(i + 1), pos: geo.Offset(center, (r.Float64()*2-1)*8000, (r.Float64()*2-1)*8000)}
		f.report(1, riders[i].id, riders[i].pos, 0)
	}
	for range 200 {
		radius := 100 + r.Float64()*6000
		limit := 1 + r.IntN(100)
		q := geo.Offset(center, (r.Float64()*2-1)*3000, (r.Float64()*2-1)*3000)
		hits, err := f.idx.Nearby(t.Context(), 1, q, radius, limit)
		if err != nil {
			t.Fatal(err)
		}
		// 存进去的坐标被压过（差几十厘米），离圆周 2 米以内的骑手算在哪边都对，不拿来比。
		var want []riderPos
		ambiguous := map[int64]bool{}
		for _, rp := range riders {
			d := geo.Haversine(q, rp.pos)
			switch {
			case math.Abs(d-radius) < 2:
				ambiguous[rp.id] = true
			case d < radius:
				want = append(want, rp)
			}
		}
		slices.SortFunc(want, func(a, b riderPos) int { return cmp.Compare(geo.Haversine(q, a.pos), geo.Haversine(q, b.pos)) })

		if !slices.IsSortedFunc(hits, func(a, b rider.Hit) int { return cmp.Compare(a.DistanceM, b.DistanceM) }) {
			t.Fatalf("hits are not sorted by distance")
		}
		if len(hits) > limit {
			t.Fatalf("%d hits with limit %d", len(hits), limit)
		}
		got := map[int64]bool{}
		for _, h := range hits {
			got[h.RiderID] = true
		}
		if len(want)+len(ambiguous) <= limit {
			// 没有被截断：圈里的每一个都要在。
			for _, rp := range want {
				if !got[rp.id] {
					t.Fatalf("radius %.0f limit %d: rider %d at %.1f m is missing", radius, limit, rp.id, geo.Haversine(q, rp.pos))
				}
			}
		} else if len(want) >= limit+len(ambiguous) {
			// 被截断了：返回的必须是最近的那些。第 limit 名之后隔着 1 米以上的骑手不该出现。
			if len(hits) != limit {
				t.Fatalf("radius %.0f limit %d: %d hits although %d riders are inside", radius, limit, len(hits), len(want))
			}
			cutoffDist := geo.Haversine(q, want[limit-1].pos)
			for _, h := range hits {
				if h.DistanceM > cutoffDist+1 {
					t.Fatalf("radius %.0f limit %d: rider %d at %.1f m returned, but the %d-th nearest is at %.1f m",
						radius, limit, h.RiderID, h.DistanceM, limit, cutoffDist)
				}
			}
		}
		for id := range got {
			inWant := slices.ContainsFunc(want, func(rp riderPos) bool { return rp.id == id })
			if !inWant && !ambiguous[id] {
				t.Fatalf("radius %.0f: rider %d returned but it is outside the circle", radius, id)
			}
		}
	}
}

// TestConcurrentReportsKeepTheNewestPosition 是位置上报的并发场景。
//
// 同一名骑手的 200 次上报被 8 个并发的调用方打乱了顺序发出去（网络上先发的后到）。每次上报的位置由它的时间戳决定，
// 所以最后索引里的位置必须正好是时间戳最大的那一次的位置，时间也是它的时间。
// 上报不是原子的话（先比时间、再写位置、再写时间是三条命令），两次上报交错起来会留下“甲的位置配乙的时间”。
func TestConcurrentReportsKeepTheNewestPosition(t *testing.T) {
	f := newFixture(t)
	const riders, reports, workers = 20, 200, 8
	posAt := func(riderID int64, seq int) geo.Point {
		return geo.Offset(center, float64(riderID)*10, float64(seq)*20)
	}
	type job struct {
		rider int64
		seq   int
	}
	var jobs []job
	for id := int64(1); id <= riders; id++ {
		for seq := 1; seq <= reports; seq++ {
			jobs = append(jobs, job{id, seq})
		}
	}
	r := rand.New(rand.NewPCG(12, 12)) //nolint:gosec // 测试数据要可重复
	r.Shuffle(len(jobs), func(i, j int) { jobs[i], jobs[j] = jobs[j], jobs[i] })

	base := f.clock.Now().Add(-20 * time.Second)
	ch := make(chan job)
	var accepted atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for j := range ch {
				at := base.Add(time.Duration(j.seq) * 50 * time.Millisecond)
				res, err := f.idx.Report(t.Context(), 1, j.rider, posAt(j.rider, j.seq), at)
				ok := res.Accepted
				if err != nil {
					t.Error(err)
					return
				}
				if ok {
					accepted.Add(1)
				}
			}
		})
	}
	for _, j := range jobs {
		ch <- j
	}
	close(ch)
	wg.Wait()

	hits := f.nearby(1, 10000, 100)
	if len(hits) != riders {
		t.Fatalf("%d riders online, want %d", len(hits), riders)
	}
	wantAt := base.Add(reports * 50 * time.Millisecond)
	for _, h := range hits {
		if !h.ReportedAt.Equal(wantAt) {
			t.Errorf("rider %d: reported at %v, want the newest %v", h.RiderID, h.ReportedAt, wantAt)
		}
		if d := geo.Haversine(h.Pos, posAt(h.RiderID, reports)); d > 1 {
			t.Errorf("rider %d: position is %.1f m away from the one in its newest report", h.RiderID, d)
		}
	}
	// 每名骑手至少有一次生效（最新的那次），最多每次都生效（碰巧按顺序到）。
	if n := accepted.Load(); n < riders || n > riders*reports {
		t.Errorf("%d reports accepted", n)
	}
	geoMembers, seenMembers := f.members(1)
	if !slices.Equal(geoMembers, seenMembers) || len(geoMembers) != riders {
		t.Errorf("geo and seen keys disagree: %d vs %d members", len(geoMembers), len(seenMembers))
	}
}

// TestConcurrentReportsOfflineAndSweepKeepTheKeysConsistent 把三种写操作搅在一起：
// 上报、下线、清理同时进行，时钟在往前走。无论怎样交错，“位置”和“上报时间”两个键里的骑手必须是同一批：
// 只在位置里的骑手永远不会过期（清理是按上报时间找的），只在上报时间里的骑手查不到却占着地方。
func TestConcurrentReportsOfflineAndSweepKeepTheKeysConsistent(t *testing.T) {
	f := newFixture(t)
	const riders = 50
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 6 {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(13, uint64(w))) //nolint:gosec // 测试数据要可重复
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := 1 + r.Int64N(riders)
				switch r.IntN(10) {
				case 0:
					if err := f.idx.SetOffline(t.Context(), 1, id); err != nil {
						t.Error(err)
						return
					}
				case 1:
					if _, err := f.idx.Sweep(t.Context(), 1); err != nil {
						t.Error(err)
						return
					}
				default:
					// 上报时间在当前时间前后几秒里乱跳：有新的、有旧的、有刚好过期的。
					at := f.clock.Now().Add(time.Duration(r.IntN(8000)-5000) * time.Millisecond)
					if _, err := f.idx.Report(t.Context(), 1, id, geo.Offset(center, float64(r.IntN(2000)), 0), at); err != nil {
						t.Error(err)
						return
					}
				}
			}
		})
	}
	// 时钟走 60 秒（两个过期时间），每一步核对一次。
	for range 60 {
		f.clock.Advance(time.Second)
		time.Sleep(5 * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	geoMembers, seenMembers := f.members(1)
	if !slices.Equal(geoMembers, seenMembers) {
		t.Fatalf("geo key has %v\nseen key has %v", geoMembers, seenMembers)
	}
	// 清理之后，留下的每一名骑手都是在线的，而且查得到。
	if _, err := f.idx.Sweep(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	n, err := f.idx.Count(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if hits := f.nearby(1, 10000, 100); int64(len(hits)) != n {
		t.Errorf("%d riders in the index after sweep but Nearby finds %d", n, len(hits))
	}
}

// 忙的骑手（rider:busy）不被查出来，而且和过期的过滤一样不让结果短缺：最近的几个都忙时，后面空闲的补上来。
func TestNearbySkipsBusyRiders(t *testing.T) {
	f := newFixture(t)
	for id := int64(1); id <= 10; id++ {
		f.report(1, id, geo.Offset(center, float64(100*id), 0), 0)
	}
	// 最近的 6 个都忙。
	for id := int64(1); id <= 6; id++ {
		if err := f.idx.SetBusy(t.Context(), 1, id, f.clock.Now().UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	hits := f.nearby(1, 5000, 3)
	if len(hits) != 3 || hits[0].RiderID != 7 || hits[1].RiderID != 8 || hits[2].RiderID != 9 {
		t.Fatalf("nearby with the six closest riders busy = %v, want riders 7, 8, 9", hits)
	}
	// 另一个城市的 busy 是另一个键。
	f.report(2, 1, center, 0)
	if hits := f.nearby(2, 1000, 5); len(hits) != 1 {
		t.Errorf("rider 1 of city 2 is hidden by the busy mark of city 1: %v", hits)
	}
	if err := f.idx.ClearBusy(t.Context(), 1, 1); err != nil {
		t.Fatal(err)
	}
	if hits := f.nearby(1, 5000, 1); len(hits) != 1 || hits[0].RiderID != 1 {
		t.Errorf("after clearing the mark: %v, want rider 1", hits)
	}
	// 清两遍、清一个不在里面的都成功。
	if err := f.idx.ClearBusy(t.Context(), 1, 1); err != nil {
		t.Errorf("clearing twice: %v", err)
	}
}

// 上报的应答带着“有没有派给你的单”，和这次上报生效与否无关。
func TestReportTellsTheRiderAboutADispatch(t *testing.T) {
	f := newFixture(t)
	report := func(offset time.Duration) rider.Reported {
		t.Helper()
		res, err := f.idx.Report(t.Context(), 1, 1, center, f.clock.Now().Add(offset))
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if res := report(0); !res.Accepted || res.Busy {
		t.Errorf("first report: %+v, want accepted and not busy", res)
	}
	if err := f.idx.SetBusy(t.Context(), 1, 1, f.clock.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	if res := report(time.Second); !res.Accepted || !res.Busy {
		t.Errorf("report while busy: %+v, want accepted and busy", res)
	}
	// 重复的、过期的上报被丢掉，但照样告诉他有单。
	if res := report(time.Second); res.Accepted || !res.Busy {
		t.Errorf("duplicate report while busy: %+v, want dropped and busy", res)
	}
	if res := report(-time.Hour); res.Accepted || !res.Busy {
		t.Errorf("stale report while busy: %+v, want dropped and busy", res)
	}
	// 下线不改变忙不忙：手里的单还在。清理也不碰 busy。
	if err := f.idx.SetOffline(t.Context(), 1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := f.idx.Sweep(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	f.clock.Advance(time.Minute)
	if res := report(0); !res.Accepted || !res.Busy {
		t.Errorf("report after going offline and back: %+v, want accepted and busy", res)
	}
	if err := f.idx.ClearBusy(t.Context(), 1, 1); err != nil {
		t.Fatal(err)
	}
	if res := report(time.Second); res.Busy {
		t.Errorf("report after the dispatch ended: %+v, want not busy", res)
	}
}
