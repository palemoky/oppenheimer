package service

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

// 分片和配额的测试（设计文档 8b（四），ADR-0070）。“不超发”靠的四条关系在 env.batchClaimed 里核对，
// 所以每个调了它的领券测试都在核对；这里是专门冲着配额的几种情形。

// 一份配额的大小：剩余的 1/16，不超过上限，不少于 1，不超过剩余。
func TestGrantSize(t *testing.T) {
	tests := []struct {
		remaining int64
		limit     int64
		want      int64
	}{
		{0, 500, 0},
		{-3, 500, 0},
		{1, 500, 1},
		{15, 500, 1},
		{16, 500, 1},
		{160, 500, 10},
		{8000, 500, 500},
		{1_000_000, 500, 500},
		{1_000_000, 1, 1}, // 上限是 1：每张券都要一份，相当于没有配额
		{1_000_000, 0, 1}, // 不合法的上限当 1
		{3, 1, 1},
	}
	for _, tt := range tests {
		if got := store.GrantSize(tt.remaining, 8, tt.limit); got != tt.want {
			t.Errorf("GrantSize(%d, 8, %d) = %d, want %d", tt.remaining, tt.limit, got, tt.want)
		}
	}
}

// 抢券：400 个用户（每个 slot 50 个）同时抢 100 张，一份配额的上限分别是 1（每张券都去全局库要）和 500。
// 一张不多，也一张不少：每个 slot 的人数都比它可能拿到的配额多，没有哪个 slot 会占着配额没人领。
// 不开死锁重试：这个场景本身不应该死锁。
func TestClaimAcrossSlotsNoOversell(t *testing.T) {
	for _, limit := range []int64{1, 500} {
		e := newEnvWith(t, WithGrantLimit(limit))
		e.noRetry()
		const total, users = 100, 400
		batch := e.batch(t, e.template(t, fixed20), total, 1)

		var ok atomic.Int64
		var wg sync.WaitGroup
		start := make(chan struct{})
		for u := range users {
			wg.Go(func() {
				<-start
				_, err := e.claim(t.Context(), int64(u+1), batch, "k")
				switch {
				case err == nil:
					ok.Add(1)
				case errx.Is(err, errx.ReasonCouponSoldOut):
				default:
					t.Errorf("limit %d, user %d: unexpected error %v", limit, u+1, err)
				}
			})
		}
		close(start)
		wg.Wait()
		if n := e.batchClaimed(t, batch); n != total || ok.Load() != total {
			t.Errorf("limit %d: %d coupons, %d successful claims; want %d", limit, n, ok.Load(), total)
		}
		b, _, err := e.store.GetBatch(t.Context(), batch)
		if err != nil {
			t.Fatal(err)
		}
		if b.Allocated != total {
			t.Errorf("limit %d: allocated = %d, want all %d handed out", limit, b.Allocated, total)
		}
	}
}

// 要配额的两步之间崩溃：全局库里已经记了这个 slot 多一份，分片库还不知道。
// 下一次有人在这个 slot 上领券时补上（全局已经分完也照样读出累计值），那一张没有丢，也没有多。
func TestRefillHealsAfterCrashBetweenTheTwoSteps(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 1, 1)
	slot := e.store.SlotOfUser(7)

	// 第一步做了，第二步没做。
	g, found, err := e.store.GrantQuota(t.Context(), batch, slot, DefaultGrantLimit)
	if err != nil || !found || g.Granted != 1 || g.Quota != 1 || g.Remaining != 0 {
		t.Fatalf("grant: %+v, found %v, err %v", g, found, err)
	}
	if q, found, err := e.store.GetSlotQuota(t.Context(), slot, batch); err != nil || found {
		t.Fatalf("the shard already has a quota row: %+v, err %v", q, err)
	}

	// 别的 slot 上的人领不到：全局分完了。
	_, err = e.claim(t.Context(), 8, batch, "k")
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponSoldOut)
	// 这个 slot 上的人领得到那一张。
	e.mustClaim(t, 7, batch, "k")
	_, err = e.claim(t.Context(), 15, batch, "k") // 15 和 7 在同一个 slot
	wantErr(t, err, codes.FailedPrecondition, errx.ReasonCouponSoldOut)

	if n := e.batchClaimed(t, batch); n != 1 {
		t.Errorf("claimed = %d, want 1", n)
	}
	if q, _, err := e.store.GetSlotQuota(t.Context(), slot, batch); err != nil || q.Quota != 1 || q.Claimed != 1 {
		t.Errorf("slot quota = %+v, err %v; want 1 of 1", q, err)
	}
}

// 把配额提到一个累计值：重复做、旧的值晚到，结果都一样。
func TestRaiseQuotaIsIdempotentAndMonotonic(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 100, 1)
	for _, step := range []struct{ quota, want int64 }{{5, 5}, {5, 5}, {9, 9}, {3, 9}, {9, 9}} {
		left, err := e.store.RaiseQuota(t.Context(), 3, batch, step.quota)
		if err != nil || left != step.want {
			t.Fatalf("RaiseQuota(%d): left %d, err %v; want %d", step.quota, left, err, step.want)
		}
	}
}

// 两个实例（各有各的进程内状态）同时给同一个 slot 要配额、领券：各要各的没有害处，合起来不超发。
func TestTwoInstancesRefillTheSameSlot(t *testing.T) {
	e := newEnv(t)
	e.noRetry()
	other := New(e.store, e.svc.ids, e.svc.logger, WithClock(e.svc.now), WithTxRetry(e.svc.txRetry))
	const total, users = 40, 80
	batch := e.batch(t, e.template(t, fixed20), total, 1)

	var ok atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for u := range users {
		svc := e.svc
		if u%2 == 1 {
			svc = other
		}
		user := int64(u)<<6 | 7 // 都在 slot 7 上
		wg.Go(func() {
			<-start
			_, err := svc.Claim(t.Context(), &couponv1.ClaimRequest{UserId: user, BatchId: batch, IdempotencyKey: "k"})
			switch {
			case err == nil:
				ok.Add(1)
			case errx.Is(err, errx.ReasonCouponSoldOut), errx.Is(err, errx.ReasonCouponUnavailable):
				// 被另一个实例连着抢走几次的请求答“暂时不可用”，客户端会重试；这里不重试。
			default:
				t.Errorf("user %d: unexpected error %v", user, err)
			}
		})
	}
	close(start)
	wg.Wait()
	n := e.batchClaimed(t, batch)
	if n != ok.Load() || n > total {
		t.Errorf("%d coupons, %d successful claims, total %d", n, ok.Load(), total)
	}
	// 只有一个 slot 有人：全局分给它的都在它手里，别的 slot 一份都没有拿。
	for slot := range e.store.Slots() {
		q, err := e.store.GlobalSlotQuota(t.Context(), batch, slot)
		if err != nil {
			t.Fatal(err)
		}
		if slot != 7 && q != 0 {
			t.Errorf("slot %d was granted %d, nobody claimed there", slot, q)
		}
	}
}

// 券和订单对券的占用写进了按用户算出的那个 slot，别的 slot 里没有。
func TestRowsLandInTheUsersSlot(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 10, 1)
	for _, user := range []int64{7, 8, 1 << 20, 1<<40 | 3} {
		want := int(user & 7)
		c := e.mustClaim(t, user, batch, "k")
		if _, err := e.svc.Lock(t.Context(), lockReq(900, user, c.GetUserCouponId())); err != nil {
			t.Fatalf("user %d: lock: %v", user, err)
		}
		for table, where := range map[string]string{
			"user_coupon":      "user_coupon_id = ?",
			"user_batch_claim": "user_id = ?",
			"coupon_lock":      "order_id = ?",
			"coupon_lock_item": "order_id = ?",
			"coupon_flow":      "user_coupon_id = ?",
		} {
			arg := c.GetUserCouponId()
			switch table {
			case "user_batch_claim":
				arg = user
			case "coupon_lock", "coupon_lock_item":
				arg = oid(user, 900)
			}
			// 这几张表里一个键可以有几行（流水），用聚合一次问清：有几行、是不是都在该在的 slot。
			var n, elsewhere int
			err := e.db.QueryRowContext(t.Context(),
				`SELECT COUNT(*), COALESCE(SUM(slot <> ?), 0) FROM `+table+` WHERE `+where, want, arg).Scan(&n, &elsewhere)
			if err != nil {
				t.Fatal(err)
			}
			if n == 0 || elsewhere != 0 {
				t.Errorf("user %d: %d %s rows, %d of them outside slot %d", user, n, table, elsewhere, want)
			}
		}
	}
}

// 事务绑定在一个 slot 上：不属于它的用户、基因对不上的券号、别的 slot 的订单，写入时报错，而不是悄悄写到找不到的地方。
func TestTxRejectsRowsOfAnotherSlot(t *testing.T) {
	e := newEnv(t)
	batch := e.batch(t, e.template(t, fixed20), 10, 1)
	coupon := func(id, user int64) store.UserCoupon {
		return store.UserCoupon{
			ID: id, UserID: user, BatchID: batch, TemplateID: 1, Status: store.CouponAvailable,
			ValidFrom: t0, ValidUntil: t0.Add(24 * time.Hour), ClaimKey: "k", ClaimedAt: t0,
		}
	}
	tests := map[string]func(tx *store.Tx) error{
		"user of another slot": func(tx *store.Tx) error { return tx.LockUserClaim(t.Context(), 8, batch) },
		"coupon of a user of another slot": func(tx *store.Tx) error {
			_, err := tx.InsertUserCoupon(t.Context(), coupon(1<<8, 8))
			return err
		},
		"coupon id with another gene": func(tx *store.Tx) error {
			_, err := tx.InsertUserCoupon(t.Context(), coupon(1<<8|3, 7))
			return err
		},
		"order of another slot": func(tx *store.Tx) error {
			_, _, err := tx.InsertLockOrLock(t.Context(), store.Lock{OrderID: oid(8, 1), UserID: 8, Status: store.LockLocked})
			return err
		},
	}
	for name, fn := range tests {
		if err := e.store.InSlotTx(t.Context(), 7, fn); err == nil {
			t.Errorf("%s: accepted in a transaction on slot 7", name)
		}
	}
	// 订单号和用户不在一个 slot 的锁券请求在进事务之前就被拒绝。
	c := e.mustClaim(t, 7, batch, "k")
	req := lockReq(1, 7, c.GetUserCouponId())
	req.OrderId = oid(8, 1)
	_, err := e.svc.Lock(t.Context(), req)
	wantErr(t, err, codes.InvalidArgument, errx.ReasonInvalidArgument)
	e.wantCoupon(t, 7, c.GetUserCouponId(), store.CouponAvailable, 0)
}
