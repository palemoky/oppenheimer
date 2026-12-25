package rider_test

import (
	"cmp"
	"errors"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/palemoky/oppenheimer/services/location/internal/geo"
	"github.com/palemoky/oppenheimer/services/location/internal/rider"
)

// stored 直接从 Redis 读一个城市的位置索引里每名骑手的分数和 GEOPOS 给的坐标。测试拿它当“事实”。
type stored struct {
	id    int64
	score uint64
	pos   geo.Point
}

func (f *fixture) stored(city int32) []stored {
	f.t.Helper()
	key := f.prefix + "rider:geo:{" + strconv.Itoa(int(city)) + "}"
	zs, err := f.rdb.ZRangeWithScores(f.t.Context(), key, 0, -1).Result()
	if err != nil {
		f.t.Fatal(err)
	}
	out := make([]stored, len(zs))
	members := make([]string, len(zs))
	for i, z := range zs {
		members[i] = z.Member.(string)
		id, err := strconv.ParseInt(members[i], 10, 64)
		if err != nil {
			f.t.Fatal(err)
		}
		out[i] = stored{id: id, score: uint64(z.Score)}
	}
	if len(members) == 0 {
		return nil
	}
	poss, err := f.rdb.GeoPos(f.t.Context(), key, members...).Result()
	if err != nil {
		f.t.Fatal(err)
	}
	for i, p := range poss {
		out[i].pos = geo.Point{Lat: p.Latitude, Lng: p.Longitude}
	}
	return out
}

// Redis 的 GEO 把坐标存成什么分数、从分数解出什么坐标，这里的算法要和它一模一样：
// 按格子计数和取点靠的都是“一个格子是分数上连续的一段”。Redis 改了存法的话这个用例先坏。
func TestScoreEncodingMatchesRedis(t *testing.T) {
	f := newFixture(t)
	rng := rand.New(rand.NewPCG(1, 2))
	want := map[int64]geo.Point{}
	// 全球范围的随机点，加上几个贴着边界的。
	pts := []geo.Point{
		{Lat: 0, Lng: 0},
		{Lat: -rider.MaxAbsLat, Lng: -180},
		{Lat: 85.05, Lng: 179.999999},
		{Lat: 31.23, Lng: 121.47},
		{Lat: -33.8688, Lng: 151.2093},
		{Lat: 1e-9, Lng: -1e-9},
	}
	for range 3000 {
		pts = append(pts, geo.Point{Lat: (rng.Float64()*2 - 1) * 85, Lng: (rng.Float64()*2 - 1) * 180})
	}
	for i, p := range pts {
		id := int64(i + 1)
		want[id] = p
		if !f.report(1, id, p, 0) {
			t.Fatalf("report %d was dropped", id)
		}
	}
	got := f.stored(1)
	if len(got) != len(pts) {
		t.Fatalf("stored %d riders, want %d", len(got), len(pts))
	}
	for _, s := range got {
		if enc := rider.ScoreOf(want[s.id]); enc != s.score {
			t.Errorf("rider %d at %+v: ScoreOf = %d, Redis stored %d", s.id, want[s.id], enc, s.score)
		}
		// 两边的浮点运算次序不完全一样（还可能被编译器合并成乘加），只要求差在纳米以内。
		dec := rider.PointOf(s.score)
		if math.Abs(dec.Lat-s.pos.Lat) > 1e-11 || math.Abs(dec.Lng-s.pos.Lng) > 1e-11 {
			t.Errorf("rider %d: PointOf = %+v, GEOPOS = %+v", s.id, dec, s.pos)
		}
	}
}

func TestGridNeverExceedsTheCellLimit(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for range 2000 {
		// 从整个地球到几米见方的矩形都试。
		span := 180 * math.Pow(10, -rng.Float64()*7)
		lat, lng := (rng.Float64()*2-1)*80, (rng.Float64()*2-1)*170
		box := geo.Box{MinLat: lat, MaxLat: min(lat+span/2, 85), MinLng: lng, MaxLng: min(lng+span, 180)}
		limit := 1 + rng.IntN(1000)
		cells, bits := rider.GridFor(box, limit)
		if cells > uint64(limit) {
			t.Fatalf("box %+v limit %d: %d cells at %d bits", box, limit, cells, bits)
		}
	}
	// 一个点也是合法的矩形：最细的一档，一个格子。
	if cells, bits := rider.GridFor(geo.Box{MinLat: 31, MaxLat: 31, MinLng: 121, MaxLng: 121}, 600); cells != 1 || bits != 52 {
		t.Errorf("a single point: %d cells at %d bits, want 1 at 52", cells, bits)
	}
}

// scatter 在 center 周围 radiusM 米的方块里随机上报 n 名骑手，号从 firstID 起。
func (f *fixture) scatter(rng *rand.Rand, city int32, firstID int64, n int, around geo.Point, radiusM float64) {
	f.t.Helper()
	for i := range n {
		p := geo.Offset(around, (rng.Float64()*2-1)*radiusM, (rng.Float64()*2-1)*radiusM)
		if !f.report(city, firstID+int64(i), p, 0) {
			f.t.Fatalf("report %d was dropped", firstID+int64(i))
		}
	}
}

func TestViewCountsCellsLikeBruteForce(t *testing.T) {
	f := newFixture(t)
	rng := rand.New(rand.NewPCG(5, 6))
	f.scatter(rng, 1, 1, 3000, center, 8000)
	// 别的城市的骑手不该被数进来。
	f.scatter(rng, 2, 100000, 50, center, 8000)
	all := f.stored(1)

	// 视野只盖住一部分骑手，这样边上的格子、视野外的骑手都有。
	sw, ne := geo.Offset(center, -5000, -3000), geo.Offset(center, 6000, 4000)
	box := geo.Box{MinLat: sw.Lat, MaxLat: ne.Lat, MinLng: sw.Lng, MaxLng: ne.Lng}
	v, err := f.idx.View(t.Context(), 1, box, 600, 100)
	if err != nil {
		t.Fatal(err)
	}
	if v.Detailed || len(v.Riders) != 0 {
		t.Fatalf("3000 riders with a limit of 100 points: Detailed = %v, %d riders", v.Detailed, len(v.Riders))
	}
	if len(v.Cells) == 0 || len(v.Cells) > 600 {
		t.Fatalf("%d cells, want 1..600", len(v.Cells))
	}
	var sum int64
	inSomeCell := map[int64]bool{}
	for _, c := range v.Cells {
		var want int64
		for _, s := range all {
			// 存下来的坐标是 52 位格子的中心，不会正好落在粗格子的边上，含不含边都一样。
			if c.Box.Contains(s.pos) {
				want++
				if inSomeCell[s.id] {
					t.Errorf("rider %d is in two cells", s.id)
				}
				inSomeCell[s.id] = true
			}
		}
		if c.Count != want || c.Count == 0 {
			t.Errorf("cell %+v: count %d, brute force %d", c.Box, c.Count, want)
		}
		sum += c.Count
	}
	if v.Total != sum {
		t.Errorf("Total = %d, cells add up to %d", v.Total, sum)
	}
	// 视野里的每一名骑手都在某个格子里；格子比视野大，所以合计不少于视野里的人数，但也没有把全城都算进来。
	inBox := 0
	for _, s := range all {
		if box.Contains(s.pos) {
			inBox++
			if !inSomeCell[s.id] {
				t.Errorf("rider %d at %+v is inside the box but in no cell", s.id, s.pos)
			}
		}
	}
	if sum < int64(inBox) || sum == int64(len(all)) {
		t.Errorf("cells hold %d riders; %d are inside the box, %d in the city", sum, inBox, len(all))
	}
}

func TestViewListsOnlineRidersInTheBoxWhenTheyAreFew(t *testing.T) {
	f := newFixture(t)
	rng := rand.New(rand.NewPCG(7, 8))
	// 先上报的一批后来过期了，但还没被清理：格子的计数里有他们，逐个列出来时没有。
	f.scatter(rng, 1, 1000, 40, center, 3000)
	f.clock.Advance(rider.DefaultTTL + time.Second)
	f.scatter(rng, 1, 1, 300, center, 3000)
	f.clock.Advance(4 * time.Second)
	reportedAt := f.clock.Now().Add(-4 * time.Second)
	// 一名骑手下线了。
	if err := f.idx.SetOffline(t.Context(), 1, 5); err != nil {
		t.Fatal(err)
	}

	sw, ne := geo.Offset(center, -2000, -1000), geo.Offset(center, 1500, 2500)
	box := geo.Box{MinLat: sw.Lat, MaxLat: ne.Lat, MinLng: sw.Lng, MaxLng: ne.Lng}
	var want []int64
	pos := map[int64]geo.Point{}
	for _, s := range f.stored(1) {
		pos[s.id] = s.pos
		if s.id < 1000 && box.Contains(s.pos) {
			want = append(want, s.id)
		}
	}
	slices.Sort(want)
	if len(want) < 50 || len(want) > 250 {
		t.Fatalf("%d riders are inside the box; the box should hold a part of the 300", len(want))
	}
	// 视野里的三名骑手有单。
	busy := map[int64]bool{want[0]: true, want[len(want)/2]: true, want[len(want)-1]: true}
	for id := range busy {
		if err := f.idx.SetBusy(t.Context(), 1, id, f.clock.Now().UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	v, err := f.idx.View(t.Context(), 1, box, 600, 2000)
	if err != nil {
		t.Fatal(err)
	}
	if !v.Detailed || len(v.Cells) != 0 {
		t.Fatalf("340 riders with a limit of 2000 points: Detailed = %v, %d cells", v.Detailed, len(v.Cells))
	}
	if !v.AsOf.Equal(f.clock.Now()) {
		t.Errorf("AsOf = %v, want the index clock %v", v.AsOf, f.clock.Now())
	}
	slices.SortFunc(v.Riders, func(a, b rider.Position) int { return cmp.Compare(a.RiderID, b.RiderID) })
	got := make([]int64, len(v.Riders))
	for i, r := range v.Riders {
		got[i] = r.RiderID
	}
	if !slices.Equal(got, want) {
		t.Fatalf("riders in the box:\n got %v\nwant %v", got, want)
	}
	if v.Total != int64(len(want)) {
		t.Errorf("Total = %d, want %d", v.Total, len(want))
	}
	for _, r := range v.Riders {
		if math.Abs(r.Pos.Lat-pos[r.RiderID].Lat) > 1e-11 || math.Abs(r.Pos.Lng-pos[r.RiderID].Lng) > 1e-11 {
			t.Errorf("rider %d: Pos = %+v, GEOPOS = %+v", r.RiderID, r.Pos, pos[r.RiderID])
		}
		if !r.ReportedAt.Equal(reportedAt) {
			t.Errorf("rider %d: ReportedAt = %v, want %v", r.RiderID, r.ReportedAt, reportedAt)
		}
		if r.Busy != busy[r.RiderID] {
			t.Errorf("rider %d: Busy = %v, want %v", r.RiderID, r.Busy, busy[r.RiderID])
		}
	}

	// 视野里一个人也没有。
	far := geo.Offset(center, 20000, 20000)
	v, err = f.idx.View(t.Context(), 1, geo.Box{MinLat: far.Lat, MaxLat: far.Lat + 0.01, MinLng: far.Lng, MaxLng: far.Lng + 0.01}, 600, 2000)
	if err != nil || !v.Detailed || v.Total != 0 || len(v.Riders) != 0 {
		t.Errorf("an empty box: %+v, %v", v, err)
	}
}

func TestViewRejectsBadBoxes(t *testing.T) {
	f := newFixture(t)
	for name, box := range map[string]geo.Box{
		"min above max":        {MinLat: 32, MaxLat: 31, MinLng: 121, MaxLng: 122},
		"crosses antimeridian": {MinLat: 31, MaxLat: 32, MinLng: 170, MaxLng: -170},
		"out of range":         {MinLat: 31, MaxLat: 32, MinLng: 121, MaxLng: 181},
		"not a number":         {MinLat: math.NaN(), MaxLat: 32, MinLng: 121, MaxLng: 122},
	} {
		if _, err := f.idx.View(t.Context(), 1, box, 600, 2000); !errors.Is(err, rider.ErrBadBox) {
			t.Errorf("%s: err = %v, want ErrBadBox", name, err)
		}
	}
	// 纬度超出 Redis GEO 的范围不是错误：整个地球是地图缩到最小时的视野。
	v, err := f.idx.View(t.Context(), 1, geo.Box{MinLat: -90, MaxLat: 90, MinLng: -180, MaxLng: 180}, 600, 2000)
	if err != nil || !v.Detailed {
		t.Errorf("the whole world on an empty index: %+v, %v", v, err)
	}
}

func TestExtentClosesInOnTheRiders(t *testing.T) {
	f := newFixture(t)
	if _, ok, err := f.idx.Extent(t.Context(), 1); err != nil || ok {
		t.Fatalf("an empty city: ok = %v, err = %v", ok, err)
	}
	rng := rand.New(rand.NewPCG(9, 10))
	// 两团骑手，相隔三十公里。
	f.scatter(rng, 1, 1, 400, center, 5000)
	f.scatter(rng, 1, 1000, 200, geo.Offset(center, 30000, 12000), 3000)
	// 另一个城市在地球的另一边，不该把范围撑大。
	f.scatter(rng, 2, 5000, 20, geo.Point{Lat: -33.87, Lng: -70.6}, 5000)

	box, ok, err := f.idx.Extent(t.Context(), 1)
	if err != nil || !ok {
		t.Fatalf("Extent: ok = %v, err = %v", ok, err)
	}
	exact := geo.Box{MinLat: 90, MaxLat: -90, MinLng: 180, MaxLng: -180}
	for _, s := range f.stored(1) {
		if !box.Contains(s.pos) {
			t.Fatalf("rider %d at %+v is outside the extent %+v", s.id, s.pos, box)
		}
		exact = geo.Box{
			MinLat: min(exact.MinLat, s.pos.Lat), MaxLat: max(exact.MaxLat, s.pos.Lat),
			MinLng: min(exact.MinLng, s.pos.Lng), MaxLng: max(exact.MaxLng, s.pos.Lng),
		}
	}
	// 比精确的外接矩形大不到一个格子：每条边多出来的不超过精确跨度的四分之一。
	latSpan, lngSpan := exact.MaxLat-exact.MinLat, exact.MaxLng-exact.MinLng
	if exact.MinLat-box.MinLat > latSpan/4 || box.MaxLat-exact.MaxLat > latSpan/4 ||
		exact.MinLng-box.MinLng > lngSpan/4 || box.MaxLng-exact.MaxLng > lngSpan/4 {
		t.Errorf("extent %+v is much larger than the riders' bounding box %+v", box, exact)
	}
}

// 页面开着的时候骑手一直在上报、下线、被清理。读的几次往返之间不要求一致，但不能出错，也不能读出不在线的人。
func TestViewWhileRidersComeAndGo(t *testing.T) {
	f := newFixture(t)
	rng := rand.New(rand.NewPCG(11, 12))
	f.scatter(rng, 1, 1, 500, center, 2000)
	box := geo.BoundingBox(center, 5000)

	done := make(chan struct{})
	go func() {
		defer close(done)
		wrng := rand.New(rand.NewPCG(13, 14))
		for i := range 2000 {
			id := int64(1 + wrng.IntN(500))
			var err error
			switch i % 4 {
			case 0:
				err = f.idx.SetOffline(t.Context(), 1, id)
			case 1:
				_, err = f.idx.Sweep(t.Context(), 1)
			default:
				p := geo.Offset(center, (wrng.Float64()*2-1)*2000, (wrng.Float64()*2-1)*2000)
				_, err = f.idx.Report(t.Context(), 1, id, p, f.clock.Now().Add(time.Duration(i)*time.Millisecond))
			}
			if err != nil && !errors.Is(err, redis.ErrClosed) {
				t.Errorf("writer: %v", err)
				return
			}
		}
	}()
	for {
		select {
		case <-done:
			return
		default:
		}
		for _, limit := range []int{0, 2000} {
			v, err := f.idx.View(t.Context(), 1, box, 300, limit)
			if err != nil {
				t.Fatalf("View: %v", err)
			}
			for _, r := range v.Riders {
				if r.RiderID < 1 || r.RiderID > 500 || !box.Contains(r.Pos) || r.ReportedAt.Before(f.clock.Now().Add(-rider.DefaultTTL)) {
					t.Fatalf("unexpected rider %+v", r)
				}
			}
		}
	}
}
