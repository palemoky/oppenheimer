package engine

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/risk"
)

func setJSON(t testing.TB, threshold int, expr string) []byte {
	t.Helper()
	if expr == "" {
		expr = fmt.Sprintf("user.cnt > %d", threshold)
	}
	b, err := json.Marshal(SetSource{
		Counters: baseCounters()[:1],
		Rules:    []RuleSource{rl("r1", sOrder, expr, "reject", "R")},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// errorCounter 数 Error 级别的日志条数。
type errorCounter struct {
	slog.Handler
	n atomic.Int64
}

func (h *errorCounter) Enabled(context.Context, slog.Level) bool { return true }
func (h *errorCounter) Handle(_ context.Context, r slog.Record) error {
	if r.Level >= slog.LevelError {
		h.n.Add(1)
	}
	return nil
}

func newHolder(t *testing.T) (*sql.DB, Store, *Holder, *errorCounter) {
	db := testdb.New(t, risk.Migrations, risk.MigrationsDir)
	st := Store{DB: db}
	ec := &errorCounter{Handler: slog.DiscardHandler}
	return db, st, NewHolder(st, slog.New(ec)), ec
}

func TestEngineStorePublish(t *testing.T) {
	ctx := t.Context()
	db, st, _, _ := newHolder(t)

	if _, err := st.ActiveVersion(ctx); !errors.Is(err, ErrNoActiveSet) {
		t.Fatalf("empty DB: err = %v, want ErrNoActiveSet", err)
	}

	v1, err := st.Publish(ctx, setJSON(t, 5, ""), "first")
	if err != nil {
		t.Fatal(err)
	}
	v2, err := st.Publish(ctx, setJSON(t, 6, ""), "second")
	if err != nil {
		t.Fatal(err)
	}
	if v2 <= v1 {
		t.Fatalf("versions not increasing: %d, %d", v1, v2)
	}
	if got, _ := st.ActiveVersion(ctx); got != v2 {
		t.Fatalf("active = %d, want %d", got, v2)
	}

	count := func() int {
		var n int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM rule_set`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := count()
	for name, content := range map[string][]byte{
		"bad expr":      setJSON(t, 0, "nope > 1"),
		"unknown field": []byte(`{"rules":[],"counters":[],"rolout":1}`),
		"malformed":     []byte(`{`),
	} {
		if _, err := st.Publish(ctx, content, name); err == nil {
			t.Errorf("%s: Publish succeeded", name)
		}
	}
	if count() != before {
		t.Fatalf("invalid publish stored a row: %d -> %d", before, count())
	}
	if got, _ := st.ActiveVersion(ctx); got != v2 {
		t.Fatalf("pointer moved by invalid publish: %d", got)
	}

	if err := st.Activate(ctx, 9999); err == nil {
		t.Fatal("Activate of nonexistent version succeeded")
	}
	if err := st.Activate(ctx, v1); err != nil {
		t.Fatal(err)
	}
	if got, _ := st.ActiveVersion(ctx); got != v1 {
		t.Fatalf("active after Activate = %d", got)
	}
}

func TestEngineHolderRefresh(t *testing.T) {
	ctx := t.Context()
	_, st, h, _ := newHolder(t)

	if h.Load() != nil {
		t.Fatal("Load before first Refresh must be nil")
	}
	if _, err := h.Refresh(ctx); !errors.Is(err, ErrNoActiveSet) {
		t.Fatalf("Refresh on empty DB: %v", err)
	}

	v1, _ := st.Publish(ctx, setJSON(t, 5, ""), "")
	changed, err := h.Refresh(ctx)
	if err != nil || !changed || h.Load().Version() != v1 {
		t.Fatalf("first refresh: changed=%v err=%v set=%v", changed, err, h.Load())
	}
	changed, err = h.Refresh(ctx)
	if err != nil || changed {
		t.Fatalf("second refresh: changed=%v err=%v", changed, err)
	}

	v2, _ := st.Publish(ctx, setJSON(t, 6, ""), "")
	changed, err = h.Refresh(ctx)
	if err != nil || !changed || h.Load().Version() != v2 {
		t.Fatalf("after publish: changed=%v err=%v", changed, err)
	}

	if err := st.Activate(ctx, v1); err != nil {
		t.Fatal(err)
	}
	changed, err = h.Refresh(ctx)
	if err != nil || !changed || h.Load().Version() != v1 {
		t.Fatalf("after rollback: changed=%v err=%v", changed, err)
	}
}

func TestEngineHolderBadVersion(t *testing.T) {
	ctx := t.Context()
	db, st, h, ec := newHolder(t)

	v1, _ := st.Publish(ctx, setJSON(t, 5, ""), "")
	if _, err := h.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	good := h.Load()

	// 绕过 Publish 直接塞一个编译不过的版本并把指针指过去（比如求值器升级后旧版本不再编译得过）。
	res, err := db.ExecContext(ctx, `INSERT INTO rule_set (content, note) VALUES (?, 'bad')`, setJSON(t, 0, "nope > 1"))
	if err != nil {
		t.Fatal(err)
	}
	bad, _ := res.LastInsertId()
	point := func(v int64) {
		t.Helper()
		if _, err := db.ExecContext(ctx, `UPDATE rule_set_active SET version = ? WHERE id = 1`, v); err != nil {
			t.Fatal(err)
		}
	}
	point(bad)

	for i := range 3 {
		changed, err := h.Refresh(ctx)
		if err == nil || changed {
			t.Fatalf("refresh %d: changed=%v err=%v, want error", i, changed, err)
		}
		if h.Load() != good {
			t.Fatalf("refresh %d: Load switched away from the previous set", i)
		}
	}
	// 同一个坏版本只编译、记错误日志一次。
	if n := ec.n.Load(); n != 1 {
		t.Fatalf("error logs = %d, want 1", n)
	}

	// 指回好的版本：恢复，不报错。
	point(v1)
	if changed, err := h.Refresh(ctx); err != nil || changed {
		t.Fatalf("back to current: changed=%v err=%v", changed, err)
	}

	// 坏版本之后发布新的好版本也能切过去，并且之前的拒绝记录不挡路。
	point(bad)
	if _, err := h.Refresh(ctx); err == nil {
		t.Fatal("expected error")
	}
	v3, err := st.Publish(ctx, setJSON(t, 7, ""), "")
	if err != nil {
		t.Fatal(err)
	}
	if changed, err := h.Refresh(ctx); err != nil || !changed || h.Load().Version() != v3 {
		t.Fatalf("recover via new publish: changed=%v err=%v", changed, err)
	}
}

// 并发：求值的 goroutine 取指针用，另一边不停发布、刷新。-race 下跑。
func TestEngineHolderConcurrent(t *testing.T) {
	ctx := t.Context()
	_, st, h, _ := newHolder(t)
	if _, err := st.Publish(ctx, setJSON(t, 5, ""), ""); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Refresh(ctx); err != nil {
		t.Fatal(err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	var evals atomic.Int64
	for g := range 8 {
		wg.Go(func() {
			pool := sync.Pool{}
			in := &Input{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserID: int64(1<<39 + g), ListsKnown: true}
			for !stop.Load() {
				set := h.Load()
				if set == nil {
					t.Error("Load returned nil after first refresh")
					return
				}
				sc, _ := pool.Get().(*Scratch)
				if !set.Owns(sc) {
					sc = set.NewScratch()
				}
				set.Prepare(sc, in)
				for i := range sc.Ops {
					sc.Out[i] = 9
				}
				res := set.Decide(sc, in, true)
				// 阈值是 5、6、7 之一，计数 9 总是命中。
				if res.Decision != riskv1.Decision_DECISION_REJECT {
					t.Errorf("decision = %v on version %d", res.Decision, set.Version())
					return
				}
				pool.Put(sc)
				evals.Add(1)
			}
		})
	}
	for i := range 30 {
		if _, err := st.Publish(ctx, setJSON(t, 5+i%3, ""), ""); err != nil {
			t.Error(err)
			break
		}
		if _, err := h.Refresh(ctx); err != nil {
			t.Error(err)
			break
		}
	}
	stop.Store(true)
	wg.Wait()
	if evals.Load() == 0 {
		t.Fatal("no evaluations ran")
	}
}
