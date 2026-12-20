package service

import (
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

const testEventTopic = "test.coupon.events"

// remindDue 是测试模板（到 t0 后三十天）的券到了提醒时间之后的一个时刻：到期前 23 小时。
var remindDue = t0.Add(29*24*time.Hour + time.Hour)

func newRemindEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	e.svc.eventTopic = testEventTopic
	return e
}

func (e *env) remind(t *testing.T) RemindResult {
	t.Helper()
	res, err := e.svc.RemindRound(t.Context(), fastExpire)
	if err != nil {
		t.Fatalf("remind round: %v", err)
	}
	return res
}

// reminders 读出本地消息表里的全部提醒，按写入的先后。
func (e *env) reminders(t *testing.T) []*eventv1.CouponEvent {
	t.Helper()
	rows, err := e.db.QueryContext(t.Context(), `SELECT topic, msg_key, payload FROM outbox ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []*eventv1.CouponEvent
	for rows.Next() {
		var (
			topic        string
			key, payload []byte
		)
		if err := rows.Scan(&topic, &key, &payload); err != nil {
			t.Fatal(err)
		}
		ev, err := eventx.UnmarshalCouponEvent(payload)
		if err != nil {
			t.Fatal(err)
		}
		if topic != testEventTopic || string(key) != string(eventx.UserKey(ev.GetUserId())) {
			t.Errorf("outbox row: topic %q, key %q, user %d", topic, key, ev.GetUserId())
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// pendingReminders 数还带着 remind_at 的券。
func (e *env) pendingReminders(t *testing.T) int {
	t.Helper()
	var n int
	if err := e.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM user_coupon WHERE remind_at IS NOT NULL`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestRemindAt(t *testing.T) {
	const lead = 24 * time.Hour
	day := func(n int) time.Time { return t0.Add(time.Duration(n) * 24 * time.Hour) }
	for name, c := range map[string]struct {
		from, until, claimed, want time.Time
	}{
		"long fixed period, claimed inside it": {day(-1), day(30), t0, day(29)},
		"exactly two leads left when claimed":  {day(-1), day(2), t0, day(1)},
		"just under two leads left":            {day(-1), day(2).Add(-time.Second), t0, time.Time{}},
		"one day after claiming":               {t0, day(1), t0, time.Time{}},
		"seven days after claiming":            {t0, day(7), t0, day(6)},
		"claimed before the period starts":     {day(5), day(10), t0, day(9)},
		"short period that starts later":       {day(5), day(6), t0, time.Time{}},
		"claimed late in a long period":        {day(-60), day(1), t0, time.Time{}},
	} {
		if got := remindAt(c.from, c.until, c.claimed, lead); !got.Equal(c.want) {
			t.Errorf("%s: remind at %v, want %v", name, got, c.want)
		}
	}
}

// 领券时把提醒时间写在券上：有效期够长的是到期前 24 小时，太短的不写。
func TestClaimSetsRemindAt(t *testing.T) {
	e := newEnv(t)
	relative := func(days int32) int64 {
		id, err := e.store.CreateTemplate(t.Context(), store.Template{Title: "t", Rule: fixed20, ValidDays: days, Layer: 2})
		if err != nil {
			t.Fatal(err)
		}
		return e.mustClaim(t, 7, e.batch(t, id, 10, 10), "d"+strconv.Itoa(int(days))).GetUserCouponId()
	}
	fixed := e.claimN(t, 7, fixed20, 1)[0]
	oneDay, week := relative(1), relative(7)

	for name, c := range map[string]struct {
		id   int64
		want time.Time
	}{
		"fixed 30 days": {fixed, t0.Add(29 * 24 * time.Hour)},
		"1 day":         {oneDay, time.Time{}},
		"7 days":        {week, t0.Add(6 * 24 * time.Hour)},
	} {
		var got *time.Time
		if err := e.db.QueryRowContext(t.Context(), `SELECT remind_at FROM user_coupon WHERE user_coupon_id = ?`, c.id).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if (got == nil) != c.want.IsZero() || (got != nil && !got.Equal(c.want)) {
			t.Errorf("%s: remind_at %v, want %v", name, got, c.want)
		}
	}
}

// 到时间之前不提醒；到了之后一个用户一条，带他所有该提醒的可用的券；被订单锁着的不进提醒；每张券只处理一次。
func TestRemindRound(t *testing.T) {
	e := newRemindEnv(t)
	seven := e.claimN(t, 7, fixed20, 4)
	if _, err := e.svc.Lock(t.Context(), lockReq(100, 7, seven[3])); err != nil {
		t.Fatal(err)
	}
	eight := e.claimN(t, 8, fixed20, 1)
	// 用户 9 的券晚 30 天到期，还没到提醒的时候。
	later, err := e.store.CreateTemplate(t.Context(), store.Template{
		Title: "later", Rule: fixed20, ValidFrom: t0, ValidUntil: t0.Add(60 * 24 * time.Hour), Layer: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	e.mustClaim(t, 9, e.batch(t, later, 10, 10), "later")

	if res := e.remind(t); res.Users != 0 || res.Skipped || len(e.reminders(t)) != 0 {
		t.Fatalf("before the reminders are due: %+v", res)
	}

	e.setNow(remindDue)
	if res := e.remind(t); res.Users != 2 || res.Coupons != 4 || res.More {
		t.Fatalf("%+v, want 2 users and 4 coupons", res)
	}
	evs := e.reminders(t)
	if len(evs) != 2 {
		t.Fatalf("%d reminders in the outbox, want 2", len(evs))
	}
	want := map[int64][]int64{7: seven[:3], 8: eight}
	for _, ev := range evs {
		ids := slices.Clone(want[ev.GetUserId()])
		slices.Sort(ids)
		body := ev.GetExpiringSoon()
		if !slices.Equal(body.GetUserCouponIds(), ids) ||
			!body.GetEarliestExpireTime().AsTime().Equal(t0.Add(30*24*time.Hour)) || !ev.GetOccurTime().AsTime().Equal(remindDue) {
			t.Errorf("reminder of user %d: %v, want coupons %v", ev.GetUserId(), ev, ids)
		}
	}
	// 只剩用户 9 的那一张还等着提醒；锁着的那张也算处理过了，状态没有被动过。
	if n := e.pendingReminders(t); n != 1 {
		t.Errorf("%d coupons still have remind_at, want 1", n)
	}
	e.wantCoupon(t, 7, seven[3], store.CouponLocked, 100)
	e.wantFlows(t, seven[0], store.FlowClaim)

	if res := e.remind(t); res.Users != 0 || len(e.reminders(t)) != 2 {
		t.Fatalf("second round: %+v, %d reminders; want nothing new", res, len(e.reminders(t)))
	}
}

// 提醒任务很久没跑、券已经到期：不提醒，标成处理过。过期任务顺手清掉 remind_at。没有打开提醒时什么都不做。
func TestRemindSkipsExpiredCoupons(t *testing.T) {
	e := newRemindEnv(t)
	e.claimN(t, 7, fixed20, 2)
	e.claimN(t, 15, fixed20, 2) // 和用户 7 在同一个 slot：下面“一轮只做一批”的上限是每个 slot 各算各的
	e.setNow(afterExpiry)

	e.svc.eventTopic = ""
	if res := e.remind(t); !res.Skipped || e.pendingReminders(t) != 4 {
		t.Fatalf("reminders disabled: %+v, %d pending; want skipped and 4 pending", res, e.pendingReminders(t))
	}
	e.svc.eventTopic = testEventTopic

	if res := e.expire(t, SweepConfig{BatchSize: 2, MaxBatches: 1, Pause: -1}); res.Expired != 2 {
		t.Fatalf("%+v, want 2 expired", res)
	}
	if n := e.pendingReminders(t); n != 2 {
		t.Errorf("%d coupons still have remind_at after expiring two, want 2", n)
	}
	if res := e.remind(t); res.Users != 0 || res.Coupons != 0 {
		t.Fatalf("%+v, want no reminders for expired coupons", res)
	}
	if n, evs := e.pendingReminders(t), e.reminders(t); n != 0 || len(evs) != 0 {
		t.Errorf("%d pending, %d reminders; want 0 and 0", n, len(evs))
	}
}

// 一轮分批扫：每批看几行，做满上限留给下一轮。同一个用户的券一次处理完，不会因为分批拆成两条。
func TestRemindRoundInBatches(t *testing.T) {
	e := newRemindEnv(t)
	for u := int64(1); u <= 5; u++ {
		e.claimN(t, u, fixed20, 3)
	}
	e.setNow(remindDue)
	cfg := SweepConfig{BatchSize: 4, MaxBatches: 2, Pause: -1}
	total := 0
	for range 5 {
		res, err := e.svc.RemindRound(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		total += res.Coupons
		if !res.More {
			break
		}
	}
	evs := e.reminders(t)
	if total != 15 || len(evs) != 5 || e.pendingReminders(t) != 0 {
		t.Fatalf("%d coupons reminded in %d events, %d pending; want 15 in 5, 0 pending", total, len(evs), e.pendingReminders(t))
	}
	for _, ev := range evs {
		if n := len(ev.GetExpiringSoon().GetUserCouponIds()); n != 3 {
			t.Errorf("reminder of user %d has %d coupons, want 3", ev.GetUserId(), n)
		}
	}
}

// 绕过互斥锁，几个任务同时处理同一个用户：只发一条提醒，券不重不漏。关掉死锁重试。
func TestRemindConcurrentWithoutTheLock(t *testing.T) {
	e := newRemindEnv(t)
	e.noRetry()
	ids := e.claimN(t, 7, fixed20, 20)
	e.setNow(remindDue)
	cfg := SweepConfig{}.withDefaults()

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		total int
	)
	start := make(chan struct{})
	for range 8 {
		wg.Go(func() {
			<-start
			n, err := e.svc.remindUser(t.Context(), cfg, 7, remindDue)
			if err != nil {
				t.Errorf("remind user: %v", err)
			}
			mu.Lock()
			total += n
			mu.Unlock()
		})
	}
	close(start)
	wg.Wait()

	evs := e.reminders(t)
	if total != len(ids) || len(evs) != 1 || e.pendingReminders(t) != 0 {
		t.Fatalf("%d coupons reminded in %d events, %d pending; want %d in 1, 0 pending", total, len(evs), e.pendingReminders(t), len(ids))
	}
	slices.Sort(ids)
	if got := evs[0].GetExpiringSoon().GetUserCouponIds(); !slices.Equal(got, ids) {
		t.Errorf("reminder lists %v, want %v", got, ids)
	}
}
