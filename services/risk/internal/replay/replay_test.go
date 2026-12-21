package replay

import (
	"bytes"
	"database/sql"
	"encoding/json/v2"
	"math"
	"reflect"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	risk "github.com/palemoky/oppenheimer/services/risk"
	"github.com/palemoky/oppenheimer/services/risk/internal/engine"
)

const testRules = `{
  "counters": [
    {"name": "user.order_cnt_1m", "kind": "count", "dim": "user", "scenes": ["order_submit"], "window": "1m", "buckets": 6},
    {"name": "device.user_cnt_1h", "kind": "distinct", "dim": "device", "member": "user", "scenes": ["order_submit"], "window": "1h", "buckets": 6}
  ],
  "rules": [
    {"id": "qty", "scene": "order_submit", "expr": "req.item_quantity > 10", "action": "reject", "reason": "QTY", "mode": "enforce"},
    {"id": "cnt", "scene": "order_submit", "expr": "user.order_cnt_1m > 5", "action": "verify", "reason": "CNT", "mode": "shadow"},
    {"id": "gone", "scene": "pay", "expr": "req.user_id > 0", "action": "reject", "reason": "GONE", "mode": "off"},
    {"id": "newdev", "scene": "order_submit", "expr": "device.user_cnt_1h > 3", "action": "reject", "reason": "DEV", "mode": "enforce"},
    {"id": "div", "scene": "order_submit", "expr": "req.item_quantity / req.coupon_count > 1", "action": "verify", "reason": "DIV", "mode": "shadow"},
    {"id": "coupon", "scene": "coupon_claim", "expr": "req.coupon_count >= 1", "action": "verify", "reason": "CPN", "mode": "enforce", "rollout": 0},
    {"id": "paydev", "scene": "pay", "expr": "!req.has_device", "action": "reject", "reason": "NODEV", "mode": "enforce", "rollout": 100}
  ]
}`

var base = time.Date(2026, 3, 4, 5, 0, 0, 0, time.UTC)

func compileTest(t *testing.T) (*engine.Set, engine.SetSource) {
	t.Helper()
	src, err := engine.Parse([]byte(testRules))
	if err != nil {
		t.Fatal(err)
	}
	set, err := engine.Compile(0, src)
	if err != nil {
		t.Fatal(err)
	}
	return set, src
}

func fInt(name string, v int64) *riskv1.Feature {
	return &riskv1.Feature{Name: name, Value: &riskv1.Feature_IntValue{IntValue: v}}
}

func fBool(name string, v bool) *riskv1.Feature {
	return &riskv1.Feature{Name: name, Value: &riskv1.Feature_BoolValue{BoolValue: v}}
}

// seeder 往 decision 表里写留痕，decision_id 自增。
type seeder struct {
	t      *testing.T
	db     *sql.DB
	nextID int64
}

func (s *seeder) add(at time.Time, scene riskv1.Scene, user int64, orig riskv1.Decision, mut func(*riskv1.DecisionRecord), feats ...*riskv1.Feature) {
	s.t.Helper()
	s.nextID++
	rec := &riskv1.DecisionRecord{
		DecisionId: s.nextID,
		Request:    &riskv1.DecideRequest{Scene: scene, UserId: user},
		Decision:   orig,
		Features:   feats,
		DecideTime: timestamppb.New(at),
	}
	if mut != nil {
		mut(rec)
	}
	blob, err := proto.Marshal(rec)
	if err != nil {
		s.t.Fatal(err)
	}
	s.insert(at, scene, user, orig, blob)
}

// garbage 写一行解不开的 record。
func (s *seeder) garbage(at time.Time, scene riskv1.Scene) {
	s.t.Helper()
	s.nextID++
	s.insert(at, scene, 1, pass, []byte{0xff, 0xff, 0xff})
}

func (s *seeder) insert(at time.Time, scene riskv1.Scene, user int64, orig riskv1.Decision, blob []byte) {
	s.t.Helper()
	testdb.MustExec(s.t, s.db, `INSERT INTO decision (decision_id, user_id, scene, decision, rule_set_version, degraded, decide_time, record)
		VALUES (?, ?, ?, ?, 1, 0, ?, ?)`, s.nextID, user, int32(scene), int32(orig), at, blob)
}

const (
	pass   = riskv1.Decision_DECISION_PASS
	verify = riskv1.Decision_DECISION_VERIFY
	reject = riskv1.Decision_DECISION_REJECT
	order  = riskv1.Scene_SCENE_ORDER_SUBMIT
	claim  = riskv1.Scene_SCENE_COUPON_CLAIM
	pay    = riskv1.Scene_SCENE_PAY
)

// seedMain 造主测试的数据：范围 [base, base+1h) 里 32 行（29 行能回放、3 行不能），范围外 2 行。
// 每 4 行共用一个 decide_time，配合小的页长测分页边界。
func seedMain(t *testing.T, db *sql.DB) {
	s := &seeder{t: t, db: db}
	i := 0
	at := func() time.Time {
		tm := base.Add(time.Duration(i/4) * time.Second)
		i++
		return tm
	}
	// A：正常用户 101..110 下单，全没命中。
	for u := range int64(10) {
		s.add(at(), order, 101+u, pass, nil,
			fInt("req.item_quantity", 1), fInt("req.coupon_count", 1), fInt("user.order_cnt_1m", 1))
	}
	// B：攻击用户 9001..9005 各两单，第二单当时被拒，并且只有第二单记着新计数。
	for u := range int64(5) {
		feats := []*riskv1.Feature{fInt("req.item_quantity", 20), fInt("req.coupon_count", 0), fInt("user.order_cnt_1m", 8)}
		s.add(at(), order, 9001+u, pass, nil, feats...)
		s.add(at(), order, 9001+u, reject, nil, append(feats, fInt("device.user_cnt_1h", 5))...)
	}
	// C：正常用户 111，降级下决定的两单，没有计数。
	for range 2 {
		s.add(at(), order, 111, pass, func(r *riskv1.DecisionRecord) { r.Degraded = true },
			fInt("req.item_quantity", 20), fInt("req.coupon_count", 2))
	}
	// D：正常用户 101..104 领券，其中一条当时凭证免了验证。
	for u := range int64(4) {
		s.add(at(), claim, 101+u, pass, func(r *riskv1.DecisionRecord) { r.VerifyWaived = u == 0 }, fInt("req.coupon_count", 1))
	}
	// E：支付。攻击用户没设备号；正常用户 105 有设备号、当时被要求验证；106 没记 has_device。
	s.add(at(), pay, 9006, pass, nil, fBool("req.has_device", false))
	s.add(at(), pay, 105, verify, nil, fBool("req.has_device", true))
	s.add(at(), pay, 106, pass, nil, fInt("req.user_id", 106))
	// F：两行解不开，一行决策不合法。
	s.garbage(at(), order)
	s.garbage(at(), pay)
	s.add(at(), order, 1, riskv1.Decision_DECISION_UNSPECIFIED, nil)
	// G：范围外：From 之前一毫秒、恰好在 To 上。
	s.add(base.Add(-time.Millisecond), order, 9001, pass, nil, fInt("req.item_quantity", 20))
	s.add(base.Add(time.Hour), order, 9001, pass, nil, fInt("req.item_quantity", 20))
}

func TestReplayRun(t *testing.T) {
	db := testdb.New(t, risk.Migrations, risk.MigrationsDir)
	seedMain(t, db)
	set, src := compileTest(t)
	attack, err := ParseUserRanges("9000-9010")
	if err != nil {
		t.Fatal(err)
	}

	for _, pageSize := range []int{0, 1, 3, 4, 5, 100} {
		res, err := Run(t.Context(), db, set, Options{
			From: base, To: base.Add(time.Hour), AttackUsers: attack, Rules: src.Rules, PageSize: pageSize,
		})
		if err != nil {
			t.Fatal(err)
		}
		if res.Scanned != 32 || res.Replayed != 29 || res.Undecodable != 3 || res.Degraded != 2 || res.VerifyWaived != 1 {
			t.Fatalf("page %d: scanned %d replayed %d undecodable %d degraded %d waived %d", pageSize,
				res.Scanned, res.Replayed, res.Undecodable, res.Degraded, res.VerifyWaived)
		}
		if res.Truncated || res.Limit != DefaultLimit || res.Scene != "all" {
			t.Errorf("truncated %v limit %d scene %q", res.Truncated, res.Limit, res.Scene)
		}
		if want := base.Add(7 * time.Second); !res.LastDecideTime.Equal(want) {
			t.Errorf("last decide time %v, want %v", res.LastDecideTime, want)
		}

		wantRules := []RuleStats{
			{ID: "qty", Scene: "order_submit", Action: "reject", Mode: "enforce", Rollout: 100, Hit: 12, Miss: 10, HitAlreadyBlocked: 5},
			{ID: "cnt", Scene: "order_submit", Action: "verify", Mode: "shadow", Hit: 10, Miss: 10, Missing: 2, HitAlreadyBlocked: 5},
			{ID: "newdev", Scene: "order_submit", Action: "reject", Mode: "enforce", Rollout: 100, Hit: 5, Missing: 17, HitAlreadyBlocked: 5},
			{ID: "div", Scene: "order_submit", Action: "verify", Mode: "shadow", Hit: 2, Miss: 10, Error: 10},
			{ID: "coupon", Scene: "coupon_claim", Action: "verify", Mode: "enforce", Hit: 4},
			{ID: "paydev", Scene: "pay", Action: "reject", Mode: "enforce", Rollout: 100, Hit: 1, Miss: 1, Missing: 1},
		}
		if len(res.Rules) != len(wantRules) {
			t.Fatalf("page %d: %d rules", pageSize, len(res.Rules))
		}
		for i, want := range wantRules {
			if *res.Rules[i] != want {
				t.Errorf("page %d rule %d:\n got %+v\nwant %+v", pageSize, i, *res.Rules[i], want)
			}
		}
		if !reflect.DeepEqual(res.OffRules, []string{"gone"}) {
			t.Errorf("off rules %v", res.OffRules)
		}

		wantChanges := Changes{
			AsWritten: Matrix{
				FromPass:   Row{ToPass: 15, ToReject: 8},
				FromVerify: Row{ToPass: 1},
				FromReject: Row{ToReject: 5},
				Changed:    9,
			},
			AllEnforced: Matrix{
				FromPass:   Row{ToPass: 11, ToVerify: 4, ToReject: 8},
				FromVerify: Row{ToPass: 1},
				FromReject: Row{ToReject: 5},
				Changed:    13,
			},
		}
		if res.Changes != wantChanges {
			t.Errorf("page %d changes:\n got %+v\nwant %+v", pageSize, res.Changes, wantChanges)
		}

		l := res.Labels
		if l == nil {
			t.Fatal("no labels")
		}
		checkLabels(t, "requests", l.Requests, 11, 18, [3][2]int64{{5, 1}, {11, 2}, {11, 6}})
		checkLabels(t, "users", l.Users, 6, 11, [3][2]int64{{5, 1}, {6, 1}, {6, 5}})
		if l.AttackUsers != "9000-9010" || l.Note == "" {
			t.Errorf("labels header %q %q", l.AttackUsers, l.Note)
		}
		if len(res.Caveats) != len(Caveats) {
			t.Errorf("caveats %d", len(res.Caveats))
		}
	}
}

// checkLabels 核对一种口径下的分母、三种决策（原决策、as_written、all_enforced）下被拦的数 {攻击, 正常} 和比例。
func checkLabels(t *testing.T, name string, got LabelStats, attack, normal int64, blocked [3][2]int64) {
	t.Helper()
	if got.Attack != attack || got.Normal != normal {
		t.Errorf("%s: attack %d normal %d, want %d %d", name, got.Attack, got.Normal, attack, normal)
	}
	for i, r := range []Rates{got.Original, got.AsWritten, got.AllEnforced} {
		want := blocked[i]
		if r.AttackBlocked != want[0] || r.NormalBlocked != want[1] {
			t.Errorf("%s[%d]: blocked attack %d normal %d, want %v", name, i, r.AttackBlocked, r.NormalBlocked, want)
		}
		if r.BlockRate == nil || math.Abs(*r.BlockRate-float64(want[0])/float64(attack)) > 1e-12 {
			t.Errorf("%s[%d]: block rate %v", name, i, r.BlockRate)
		}
		if r.FalseBlockRate == nil || math.Abs(*r.FalseBlockRate-float64(want[1])/float64(normal)) > 1e-12 {
			t.Errorf("%s[%d]: false block rate %v", name, i, r.FalseBlockRate)
		}
	}
}

func TestReplaySceneFilter(t *testing.T) {
	db := testdb.New(t, risk.Migrations, risk.MigrationsDir)
	seedMain(t, db)
	set, src := compileTest(t)
	res, err := Run(t.Context(), db, set, Options{From: base, To: base.Add(time.Hour), Scene: pay, Rules: src.Rules, PageSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	// 支付的 3 行加一行解不开的。
	if res.Scanned != 4 || res.Replayed != 3 || res.Undecodable != 1 || res.Scene != "pay" {
		t.Errorf("scanned %d replayed %d undecodable %d scene %q", res.Scanned, res.Replayed, res.Undecodable, res.Scene)
	}
	if len(res.Rules) != 1 || res.Rules[0].ID != "paydev" || !reflect.DeepEqual(res.OffRules, []string{"gone"}) {
		t.Errorf("rules %v off %v", res.Rules, res.OffRules)
	}
	if res.Labels != nil {
		t.Error("labels without -attack-users")
	}
}

// 同一个 decide_time 上的很多行跨好几页：不丢不重。用 limit 截断时也一样。
func TestReplayPagination(t *testing.T) {
	db := testdb.New(t, risk.Migrations, risk.MigrationsDir)
	s := &seeder{t: t, db: db}
	// 23 行在同一毫秒，再 7 行各自一个时间。命中的规则对每行都命中一次，用命中数核对每行只算一次。
	for range 23 {
		s.add(base.Add(5*time.Millisecond), order, 7, pass, nil, fInt("req.item_quantity", 50))
	}
	for i := range 7 {
		s.add(base.Add(time.Duration(i)*time.Minute+time.Second), order, 8, pass, nil, fInt("req.item_quantity", 50))
	}
	set, _ := compileTest(t)
	for _, pageSize := range []int{1, 2, 5, 22, 23, 24, 30, 31} {
		res, err := Run(t.Context(), db, set, Options{From: base, To: base.Add(time.Hour), PageSize: pageSize})
		if err != nil {
			t.Fatal(err)
		}
		if res.Scanned != 30 || res.Rules[0].Hit != 30 || res.Changes.AsWritten.FromPass.ToReject != 30 || res.Truncated {
			t.Errorf("page %d: scanned %d hits %d rejects %d truncated %v", pageSize, res.Scanned, res.Rules[0].Hit,
				res.Changes.AsWritten.FromPass.ToReject, res.Truncated)
		}
	}
	for _, tt := range []struct {
		limit, page int
		truncated   bool
	}{{10, 4, true}, {10, 100, true}, {23, 5, true}, {29, 30, true}, {30, 7, false}, {30, 100, false}, {31, 3, false}} {
		res, err := Run(t.Context(), db, set, Options{From: base, To: base.Add(time.Hour), PageSize: tt.page, Limit: tt.limit})
		if err != nil {
			t.Fatal(err)
		}
		want := int64(min(tt.limit, 30))
		if res.Scanned != want || res.Rules[0].Hit != want || res.Truncated != tt.truncated || res.Limit != tt.limit {
			t.Errorf("limit %d page %d: scanned %d hits %d truncated %v", tt.limit, tt.page, res.Scanned, res.Rules[0].Hit, res.Truncated)
		}
	}
}

// 空的范围：全是 0，比例是 null，输出里没有 NaN。
func TestReplayEmptyRange(t *testing.T) {
	db := testdb.New(t, risk.Migrations, risk.MigrationsDir)
	seedMain(t, db)
	set, src := compileTest(t)
	res, err := Run(t.Context(), db, set, Options{
		From: base.Add(-48 * time.Hour), To: base.Add(-24 * time.Hour), Rules: src.Rules,
		AttackUsers: []UserRange{{Lo: 9000, Hi: 9010}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.Scanned != 0 || res.Changes != (Changes{}) || !res.LastDecideTime.IsZero() {
		t.Errorf("result %+v", res)
	}
	for _, r := range res.Rules {
		if r.Hit+r.Miss+r.Missing+r.Error != 0 {
			t.Errorf("rule %+v", r)
		}
	}
	if res.Labels.Requests.AsWritten.BlockRate != nil || res.Labels.Users.Original.FalseBlockRate != nil {
		t.Error("rate with a zero denominator is not null")
	}
	b, err := json.Marshal(res)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b, []byte("NaN")) || !bytes.Contains(b, []byte(`"block_rate":null`)) {
		t.Errorf("output %s", b)
	}

	if _, err := Run(t.Context(), db, set, Options{From: base, To: base}); err == nil {
		t.Error("from == to accepted")
	}
	if _, err := Run(t.Context(), db, set, Options{From: base, To: base.Add(-time.Second)}); err == nil {
		t.Error("from after to accepted")
	}
}

func TestReplayParseUserRanges(t *testing.T) {
	got, err := ParseUserRanges("1-5, 9000000000-9000099999")
	if err != nil || !reflect.DeepEqual(got, []UserRange{{1, 5}, {9000000000, 9000099999}}) {
		t.Errorf("got %v, %v", got, err)
	}
	if got, err := ParseUserRanges(""); err != nil || got != nil {
		t.Errorf("empty: %v, %v", got, err)
	}
	if got, err := ParseUserRanges("7-7"); err != nil || len(got) != 1 || !inRanges(got, 7) || inRanges(got, 8) || inRanges(got, 6) {
		t.Errorf("single: %v, %v", got, err)
	}
	for _, bad := range []string{"5", "5-", "-5", "a-b", "5-1", "0-3", "1-3,", "1-3,,4-5", "1-2-3"} {
		if got, err := ParseUserRanges(bad); err == nil {
			t.Errorf("%q accepted: %v", bad, got)
		}
	}
}

func TestReplayParseScene(t *testing.T) {
	for in, want := range map[string]riskv1.Scene{"": 0, "order_submit": order, "coupon_claim": claim, "pay": pay} {
		if got, err := ParseScene(in); err != nil || got != want {
			t.Errorf("%q = %v, %v", in, got, err)
		}
	}
	for _, bad := range []string{"refund", "PAY", " pay"} {
		if _, err := ParseScene(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
