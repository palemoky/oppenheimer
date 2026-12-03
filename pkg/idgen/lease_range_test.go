package idgen_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/testdb"
)

// 只管一段节点号的租约表（ADR-0053）：只租得到这一段里的；这一段租完就报没有号，
// 哪怕表里别的行（以前用整段时留下的、没人持有的）还空着。
func TestSQLLeaseRangeOnlyLeasesItsOwnIDs(t *testing.T) {
	db, _ := testdb.Empty(t)
	// 先按整段建一遍：模拟升级之前的版本留下的 64 行。
	if _, err := idgen.NewSQLLeaseStore(t.Context(), db); err != nil {
		t.Fatal(err)
	}
	store, err := idgen.NewSQLLeaseStoreRange(t.Context(), db, 16, 19)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int64]bool{}
	for i := range 4 {
		id, _, err := store.Acquire(t.Context(), fmt.Sprintf("owner-%d", i), time.Minute)
		if err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
		if id < 16 || id > 19 || seen[id] {
			t.Fatalf("acquire %d got worker id %d, want a fresh one in [16, 19] (seen %v)", i, id, seen)
		}
		seen[id] = true
	}
	if _, _, err := store.Acquire(t.Context(), "one-too-many", time.Minute); !errors.Is(err, idgen.ErrNoWorkerID) {
		t.Fatalf("fifth acquire: %v, want ErrNoWorkerID although ids outside the range are free", err)
	}
}

// 升级途中新旧版本并存：旧版本（整段）已经持有的号，新版本（一段）租不走；
// 旧版本持有的号在新版本那一段之外时互不相干。
func TestSQLLeaseRangeCoexistsWithFullRangeHolder(t *testing.T) {
	db, _ := testdb.Empty(t)
	full, err := idgen.NewSQLLeaseStore(t.Context(), db)
	if err != nil {
		t.Fatal(err)
	}
	// 旧版本先把 0 到 2 号租走（空表上按节点号从小到大给）。
	held := map[int64]bool{}
	for i := range 3 {
		id, _, err := full.Acquire(t.Context(), fmt.Sprintf("old-%d", i), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		held[id] = true
	}
	ranged, err := idgen.NewSQLLeaseStoreRange(t.Context(), db, 0, 3)
	if err != nil {
		t.Fatal(err)
	}
	id, _, err := ranged.Acquire(t.Context(), "new-0", time.Minute)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	if held[id] || id < 0 || id > 3 {
		t.Fatalf("new holder got worker id %d; the old version holds %v", id, held)
	}
	if _, _, err := ranged.Acquire(t.Context(), "new-1", time.Minute); !errors.Is(err, idgen.ErrNoWorkerID) {
		t.Fatalf("second acquire: %v, want ErrNoWorkerID: the rest of the range is held by the old version", err)
	}
}

func TestSQLLeaseRangeRejectsBadBounds(t *testing.T) {
	db, _ := testdb.Empty(t)
	for _, r := range [][2]int64{{-1, 3}, {4, 3}, {0, idgen.MaxWorkerID + 1}} {
		if _, err := idgen.NewSQLLeaseStoreRange(t.Context(), db, r[0], r[1]); err == nil {
			t.Errorf("range [%d, %d] accepted", r[0], r[1])
		}
	}
}

// 两张表各管一段：两个库上各租一个号，号不同；按分片键选发号器，发出来的号里的节点号跟着库走，
// 两个发号器同一毫秒发的号也不会相同。
func TestByShardUsesTheGeneratorOfTheShard(t *testing.T) {
	db0, _ := testdb.Empty(t)
	db1, _ := testdb.Empty(t)
	g0, l0, err := idgen.OpenRange(t.Context(), db0, 0, 15, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l0.Stop(t.Context()) }()
	g1, l1, err := idgen.OpenRange(t.Context(), db1, 16, 31, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l1.Stop(t.Context()) }()
	if g0.WorkerID() > 15 || g1.WorkerID() < 16 || g1.WorkerID() > 31 {
		t.Fatalf("worker ids %d and %d, want one in [0, 15] and one in [16, 31]", g0.WorkerID(), g1.WorkerID())
	}
	ids, err := idgen.NewByShard([]*idgen.Generator{g0, g1}, func(k int64) int { return int(k & 1) })
	if err != nil {
		t.Fatal(err)
	}
	seen := map[int64]bool{}
	for k := range int64(2000) {
		id, err := ids.Next(k)
		if err != nil {
			t.Fatalf("Next(%d): %v", k, err)
		}
		if seen[id] {
			t.Fatalf("duplicate id %d", id)
		}
		seen[id] = true
		want := g0.WorkerID()
		if k&1 == 1 {
			want = g1.WorkerID()
		}
		if got := idgen.WorkerOf(id); got != want {
			t.Fatalf("id for shard key %d carries worker id %d, want %d", k, got, want)
		}
	}
}

func TestNewByShardRejectsSharedWorkerID(t *testing.T) {
	a, _ := idgen.New(3)
	b, _ := idgen.New(3)
	if _, err := idgen.NewByShard([]*idgen.Generator{a, b}, func(int64) int { return 0 }); err == nil {
		t.Fatal("two generators with the same worker id accepted")
	}
	c, _ := idgen.New(4)
	ids, err := idgen.NewByShard([]*idgen.Generator{a, c}, func(int64) int { return 7 })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ids.Next(1); err == nil {
		t.Fatal("Next with an out-of-range pick succeeded")
	}
}
