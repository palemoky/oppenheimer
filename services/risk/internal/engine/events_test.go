package engine

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/services/risk/internal/window"
)

// 两个常用的事件喂的计数：订单侧数“不同的订单”，支付侧数“不同的支付单”。
func eventCounters() []CounterSource {
	return []CounterSource{
		{
			Name: "user.closed_24h", Kind: "distinct", Dim: "user", Member: "order",
			Events: []string{"order.closed", "order.cancelled"}, Window: "24h", Buckets: 12,
		},
		{
			Name: "user.payfail_1h", Kind: "distinct", Dim: "user", Member: "payment",
			Events: []string{"payment.failed", "payment.succeeded"}, Window: "1h", Buckets: 6,
		},
	}
}

func TestEngineEventCompileValid(t *testing.T) {
	set := mustCompile(t, eventCounters())
	if !set.HasEventCounters() {
		t.Fatal("HasEventCounters = false")
	}
	// 事件喂的计数也是规则里可以读的特征。
	if _, _, ok := set.Schema().Lookup("user.closed_24h"); !ok {
		t.Fatal("event counter is not a feature in the schema")
	}
}

func TestEngineEventCompileErrors(t *testing.T) {
	good := func() CounterSource { return eventCounters()[0] }
	tests := []struct {
		name   string
		mutate func(*CounterSource)
		want   []string
	}{
		{"scenes and events together", func(c *CounterSource) { c.Scenes = []string{sOrder} }, []string{"counter 0", "user.closed_24h", "not both"}},
		{"kind count", func(c *CounterSource) { c.Kind = "count" }, []string{"user.closed_24h", "kind", "distinct"}},
		{"kind empty", func(c *CounterSource) { c.Kind = "" }, []string{"user.closed_24h", "kind"}},
		{"dim device", func(c *CounterSource) { c.Dim = "device" }, []string{"user.closed_24h", "dim"}},
		{"dim empty", func(c *CounterSource) { c.Dim = "" }, []string{"user.closed_24h", "dim"}},
		{"member user", func(c *CounterSource) { c.Member = "user" }, []string{"user.closed_24h", "member"}},
		{"member empty", func(c *CounterSource) { c.Member = "" }, []string{"user.closed_24h", "member"}},
		{"unknown event", func(c *CounterSource) { c.Events = []string{"order.closed", "order.shipped"} }, []string{"user.closed_24h", "order.shipped", "not known"}},
		{"duplicate event", func(c *CounterSource) { c.Events = []string{"order.closed", "order.closed"} }, []string{"user.closed_24h", "order.closed", "twice"}},
		{"payment member with order event", func(c *CounterSource) {
			c.Member, c.Events = "payment", []string{"payment.failed", "order.paid"}
		}, []string{"user.closed_24h", "order.paid", "payment"}},
		{"bad window", func(c *CounterSource) { c.Window = "a day" }, []string{"user.closed_24h", "window"}},
		{"window not divisible", func(c *CounterSource) { c.Window, c.Buckets = "24h", 7 }, []string{"user.closed_24h"}},
		{"zero buckets", func(c *CounterSource) { c.Buckets = 0 }, []string{"user.closed_24h", "buckets"}},
		{"too many buckets", func(c *CounterSource) { c.Buckets = 100000 }, []string{"user.closed_24h", "buckets"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := good()
			tt.mutate(&c)
			_, err := Compile(1, SetSource{Counters: []CounterSource{c}})
			if err == nil {
				t.Fatal("Compile succeeded, want error")
			}
			for _, w := range tt.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("err = %q, missing %q", err, w)
				}
			}
		})
	}

	t.Run("index of the failing counter", func(t *testing.T) {
		bad := good()
		bad.Kind = "count"
		_, err := Compile(1, SetSource{Counters: []CounterSource{eventCounters()[1], bad}})
		if err == nil || !strings.Contains(err.Error(), "counter 1") {
			t.Fatalf("err = %v, want counter 1", err)
		}
	})
}

// scenes 和 events 都不写：没有任何东西会让它加一，仍然是错误（和加 events 之前一样）。
func TestEngineEventNeitherScenesNorEvents(t *testing.T) {
	src, err := Parse([]byte(`{"counters":[{"name":"c","kind":"count","dim":"user","window":"1m","buckets":6}],"rules":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Compile(1, src); err == nil || !strings.Contains(err.Error(), "scenes") {
		t.Fatalf("err = %v, want scenes error", err)
	}
	// 事件喂的计数的 JSON 能解析，也能编译。
	src, err = Parse([]byte(`{"counters":[{"name":"user.closed_24h","kind":"distinct","dim":"user","member":"order","events":["order.closed","order.cancelled"],"window":"24h","buckets":12}],"rules":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Compile(1, src); err != nil {
		t.Fatal(err)
	}
}

func TestEngineEventHasAndMaxWindow(t *testing.T) {
	t.Run("no event counters", func(t *testing.T) {
		set := mustCompile(t, baseCounters())
		if set.HasEventCounters() {
			t.Fatal("HasEventCounters = true")
		}
		for e := range numEvents {
			if got := set.MaxEventWindow(e); got != 0 {
				t.Errorf("MaxEventWindow(%d) = %v, want 0", e, got)
			}
		}
	})

	counters := append(eventCounters(), CounterSource{
		Name: "user.closed_2h", Kind: "distinct", Dim: "user", Member: "order",
		Events: []string{"order.closed"}, Window: "2h", Buckets: 4,
	})
	set := mustCompile(t, counters)
	tests := []struct {
		name string
		e    Event
		want time.Duration
	}{
		{"closed: longest of 24h/12 and 2h/4", EventOrderClosed, 24*time.Hour + 2*time.Hour},
		{"cancelled: only the 24h one", EventOrderCancelled, 24*time.Hour + 2*time.Hour},
		{"payment failed", EventPaymentFailed, time.Hour + 10*time.Minute},
		{"payment succeeded", EventPaymentSucceeded, time.Hour + 10*time.Minute},
		{"paid: nobody uses it", EventOrderPaid, 0},
		{"failed: nobody uses it", EventOrderFailed, 0},
		{"out of range", numEvents, 0},
		{"far out of range", Event(200), 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := set.MaxEventWindow(tt.e); got != tt.want {
				t.Fatalf("MaxEventWindow = %v, want %v", got, tt.want)
			}
		})
	}
}

type opRow struct {
	Name, Key, Member string
	Incr              int64
}

func rows(ops []window.Op) []opRow {
	var out []opRow
	for _, op := range ops {
		out = append(out, opRow{op.Spec.Name, op.Key, op.Member, op.Incr})
	}
	return out
}

func TestEngineEventOps(t *testing.T) {
	counters := append(eventCounters(), CounterSource{
		Name: "user.paid_1h", Kind: "distinct", Dim: "user", Member: "order",
		Events: []string{"order.paid"}, Window: "1h", Buckets: 6,
	})
	set := mustCompile(t, counters)
	tests := []struct {
		name                 string
		e                    Event
		user, order, payment string
		want                 []opRow
	}{
		{"closed counts the order", EventOrderClosed, "7", "100", "", []opRow{{"user.closed_24h", "7", "100", 0}}},
		{"cancelled counts the order", EventOrderCancelled, "7", "101", "", []opRow{{"user.closed_24h", "7", "101", 0}}},
		{"paid counts the order only (not the payment-id counter)", EventOrderPaid, "7", "102", "900", []opRow{{"user.paid_1h", "7", "102", 0}}},
		{"payment failed counts the payment", EventPaymentFailed, "7", "100", "900", []opRow{{"user.payfail_1h", "7", "900", 0}}},
		{"payment succeeded counts the payment", EventPaymentSucceeded, "7", "", "901", []opRow{{"user.payfail_1h", "7", "901", 0}}},
		{"payment key empty: payment counter skipped", EventPaymentFailed, "7", "100", "", nil},
		{"order key empty: order counter skipped", EventOrderClosed, "7", "", "", nil},
		{"user key empty: nothing", EventOrderClosed, "", "100", "900", nil},
		{"event nobody feeds", EventOrderFailed, "7", "100", "900", nil},
		{"out of range event does not panic", numEvents, "7", "100", "900", nil},
		{"far out of range event does not panic", Event(255), "7", "100", "900", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := rows(set.EventOps(tt.e, tt.user, tt.order, tt.payment, nil))
			if fmt.Sprint(got) != fmt.Sprint(tt.want) {
				t.Fatalf("ops\n got  %v\n want %v", got, tt.want)
			}
		})
	}

	t.Run("appends after dst", func(t *testing.T) {
		pre := window.Op{Key: "pre", Member: "x"}
		dst := []window.Op{pre}
		dst = set.EventOps(EventOrderClosed, "7", "100", "", dst)
		if len(dst) != 2 || dst[0].Key != "pre" || dst[1].Spec.Name != "user.closed_24h" {
			t.Fatalf("dst = %v", rows(dst))
		}
		// 什么都不加时 dst 原样返回。
		dst = set.EventOps(EventOrderClosed, "", "100", "", dst)
		if len(dst) != 2 {
			t.Fatalf("len = %d, want 2", len(dst))
		}
	})

	t.Run("two counters on one event, in declaration order", func(t *testing.T) {
		two := []CounterSource{eventCounters()[0], {
			Name: "user.closed_1h", Kind: "distinct", Dim: "user", Member: "order",
			Events: []string{"order.closed"}, Window: "1h", Buckets: 6,
		}}
		s := mustCompile(t, two)
		got := rows(s.EventOps(EventOrderClosed, "7", "100", "", nil))
		want := []opRow{{"user.closed_24h", "7", "100", 0}, {"user.closed_1h", "7", "100", 0}}
		if !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	})
}

// 事件喂的计数在请求来的时候只读：加的事一律由消费者做。
func TestEngineEventCounterReadOnlyOnRequest(t *testing.T) {
	rules := []RuleSource{
		rl("closed", sOrder, "user.closed_24h > 2", "verify", "MANY_CLOSED"),
		rl("other", sPay, "req.item_quantity > 100", "reject", "X"),
	}
	set := mustCompile(t, append(baseCounters(), eventCounters()...), rules...)

	t.Run("order_submit rule reads it without adding", func(t *testing.T) {
		sc := set.NewScratch()
		in := &Input{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserID: 42, DeviceID: "d", ClientIP: "1.1.1.1", ListsKnown: true}
		set.Prepare(sc, in)
		var found int
		for _, op := range sc.Ops {
			if op.Spec.Name != "user.closed_24h" {
				continue
			}
			found++
			if op.Key != "42" || op.Member != "" || op.Incr != 0 {
				t.Fatalf("op = %+v, want read-only on key 42", op)
			}
		}
		if found != 1 {
			t.Fatalf("event counter appears %d times in Ops, want 1", found)
		}
		if slices.ContainsFunc(sc.Ops, func(op window.Op) bool { return op.Spec.Name == "user.payfail_1h" }) {
			t.Fatal("counter read by no order_submit rule is in Ops")
		}
	})

	t.Run("scene without a reading rule does not carry it", func(t *testing.T) {
		for _, sceneID := range []riskv1.Scene{riskv1.Scene_SCENE_PAY, riskv1.Scene_SCENE_COUPON_CLAIM} {
			sc := set.NewScratch()
			set.Prepare(sc, &Input{Scene: sceneID, UserID: 42, DeviceID: "d", ClientIP: "1.1.1.1", AddressKey: "a", ListsKnown: true})
			for _, op := range sc.Ops {
				if strings.HasPrefix(op.Spec.Name, "user.closed") || strings.HasPrefix(op.Spec.Name, "user.payfail") {
					t.Fatalf("scene %v carries event counter %q", sceneID, op.Spec.Name)
				}
			}
		}
	})

	t.Run("decide uses the value from Out", func(t *testing.T) {
		tests := []struct {
			closed  int64
			wantHit bool
		}{{0, false}, {2, false}, {3, true}, {10, true}}
		for _, tt := range tests {
			sc := set.NewScratch()
			in := &Input{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserID: 42, ListsKnown: true}
			res := runDecide(set, sc, in, map[string]int64{"user.closed_24h": tt.closed}, true)
			if got := slices.Contains(hitIDs(res), "closed"); got != tt.wantHit {
				t.Errorf("closed=%d: hit = %v, want %v", tt.closed, got, tt.wantHit)
			}
			if tt.wantHit && (res.Decision != riskv1.Decision_DECISION_VERIFY || res.Reason != "MANY_CLOSED") {
				t.Errorf("closed=%d: decision %v reason %q", tt.closed, res.Decision, res.Reason)
			}
		}
	})
}
