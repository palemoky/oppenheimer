package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	inventoryv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/inventory/v1"
	"github.com/palemoky/oppenheimer/pkg/degrade"
)

func staleFixture(t *testing.T, maxAge time.Duration) (*staleStock, *degrade.Set, *time.Time) {
	t.Helper()
	set := degrade.New("inventory", slog.New(slog.DiscardHandler))
	st := newStaleStock(maxAge, set)
	now := time.Date(2026, 12, 2, 1, 30, 0, 0, time.UTC)
	st.now = func() time.Time { return now }
	return st, set, &now
}

// seen 记下一次查到的结果（settle 的返回值在这里不关心）。
func seen(ctx context.Context, st *staleStock, sku int64, resp *inventoryv1.GetStockResponse, found bool) {
	_, _, _ = st.settle(ctx, sku, resp, found, nil)
}

func stockOf(sku, available int64) *inventoryv1.GetStockResponse {
	return &inventoryv1.GetStockResponse{SkuId: sku, Available: available, Reserved: 1, Sold: 2}
}

// 库不通（errDBUnavailable）时，查过的 SKU 答上一次的数并标上 stale；没查过的照旧报错。
func TestStaleStockAnswersLastKnownWhenDBUnavailable(t *testing.T) {
	t.Parallel()
	st, _, _ := staleFixture(t, 10*time.Minute)
	ctx := t.Context()

	fresh := stockOf(7, 100)
	if got, found, err := st.settle(ctx, 7, fresh, true, nil); err != nil || !found || got != fresh || got.GetStale() {
		t.Fatalf("fresh answer changed: %v %v %v", got, found, err)
	}

	down := fmt.Errorf("get stock: %w", errDBUnavailable)
	got, found, err := st.settle(ctx, 7, nil, false, down)
	if err != nil || !found {
		t.Fatalf("settle while db is down = found %v err %v, want the last known value", found, err)
	}
	if !got.GetStale() || got.GetAvailable() != 100 || got.GetReserved() != 1 || got.GetSold() != 2 {
		t.Errorf("stale answer = %v, want available 100 with stale=true", got)
	}
	if fresh.GetStale() {
		t.Error("the remembered response was mutated; the stale flag must be set on a copy")
	}

	if _, found, err := st.settle(ctx, 8, nil, false, down); found || !errors.Is(err, errDBUnavailable) {
		t.Errorf("unknown sku while db is down = found %v err %v, want the original error", found, err)
	}
}

// 别的错误不答旧数：库答复的错误、调用方自己取消或到期，都不是“库不在”。
func TestStaleStockOnlyCoversDBUnavailable(t *testing.T) {
	t.Parallel()
	st, _, _ := staleFixture(t, 10*time.Minute)
	seen(t.Context(), st, 7, stockOf(7, 100), true)

	boom := errors.New("Error 1146: table doesn't exist")
	if _, found, err := st.settle(t.Context(), 7, nil, false, boom); found || !errors.Is(err, boom) {
		t.Errorf("other error = found %v err %v, want it returned as is", found, err)
	}

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	down := fmt.Errorf("get stock: %w", errDBUnavailable)
	if _, found, err := st.settle(cancelled, 7, nil, false, down); found || err == nil {
		t.Errorf("cancelled caller = found %v err %v, want the error", found, err)
	}
}

// 旧数有期限；SKU 不存在了就忘掉（下架的商品不再显示库存）；开关关掉之后不答旧数。
func TestStaleStockExpiresForgetsAndCanBeSwitchedOff(t *testing.T) {
	t.Parallel()
	down := fmt.Errorf("get stock: %w", errDBUnavailable)

	t.Run("expires", func(t *testing.T) {
		t.Parallel()
		st, _, now := staleFixture(t, 10*time.Minute)
		seen(t.Context(), st, 7, stockOf(7, 100), true)
		*now = now.Add(10 * time.Minute)
		if _, found, _ := st.settle(t.Context(), 7, nil, false, down); !found {
			t.Error("at exactly max age the value should still be served")
		}
		*now = now.Add(time.Second)
		if _, found, err := st.settle(t.Context(), 7, nil, false, down); found || !errors.Is(err, errDBUnavailable) {
			t.Errorf("past max age = found %v err %v, want the error", found, err)
		}
	})
	t.Run("forgets a sku that no longer exists", func(t *testing.T) {
		t.Parallel()
		st, _, _ := staleFixture(t, 10*time.Minute)
		seen(t.Context(), st, 7, stockOf(7, 100), true)
		seen(t.Context(), st, 7, nil, false)
		if _, found, _ := st.settle(t.Context(), 7, nil, false, down); found {
			t.Error("a sku that was reported missing must not be answered from memory")
		}
	})
	t.Run("switch off", func(t *testing.T) {
		t.Parallel()
		st, set, _ := staleFixture(t, 10*time.Minute)
		seen(t.Context(), st, 7, stockOf(7, 100), true)
		if err := set.Apply(SwitchStaleStock + "=off"); err != nil {
			t.Fatal(err)
		}
		if _, found, err := st.settle(t.Context(), 7, nil, false, down); found || !errors.Is(err, errDBUnavailable) {
			t.Errorf("switched off = found %v err %v, want the error", found, err)
		}
	})
	t.Run("disabled", func(t *testing.T) {
		t.Parallel()
		st := newStaleStock(0, nil)
		if st != nil {
			t.Fatal("max age 0 must disable the feature")
		}
		if _, found, err := st.settle(t.Context(), 7, nil, false, down); found || !errors.Is(err, errDBUnavailable) {
			t.Errorf("disabled = found %v err %v, want the error", found, err)
		}
	})
}

// 记满之后新的 SKU 不再记，已经记着的照常更新。
func TestStaleStockIsBounded(t *testing.T) {
	t.Parallel()
	st, _, _ := staleFixture(t, 10*time.Minute)
	for i := range int64(staleStockMaxEntries + 10) {
		st.remember(i, stockOf(i, i))
	}
	if n := len(st.bySKU); n != staleStockMaxEntries {
		t.Fatalf("entries = %d, want the cap %d", n, staleStockMaxEntries)
	}
	if _, ok := st.last(staleStockMaxEntries + 5); ok {
		t.Error("a sku beyond the cap was remembered")
	}
	st.remember(3, stockOf(3, 999))
	if got, ok := st.last(3); !ok || got.GetAvailable() != 999 {
		t.Errorf("existing entry not updated when full: %v %v", got, ok)
	}
}

// 并发地记和答（带 -race 跑）：锁只包住 map，不该有竞争，也不该把别的 SKU 的数答出来。
func TestStaleStockConcurrent(t *testing.T) {
	t.Parallel()
	st, _, _ := staleFixture(t, 10*time.Minute)
	down := fmt.Errorf("get stock: %w", errDBUnavailable)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 2000 {
				sku := int64(i % 50)
				if (i+g)%3 == 0 {
					seen(t.Context(), st, sku, stockOf(sku, sku*10), true)
					continue
				}
				got, found, _ := st.settle(t.Context(), sku, nil, false, down)
				if found && (got.GetSkuId() != sku || got.GetAvailable() != sku*10 || !got.GetStale()) {
					t.Errorf("sku %d answered with %v", sku, got)
					return
				}
			}
		})
	}
	wg.Wait()
}
