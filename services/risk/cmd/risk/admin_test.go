package main

import (
	"bytes"
	"database/sql"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/testdb"
	risk "github.com/palemoky/oppenheimer/services/risk"
)

const defaultRules = "../../rules/default.json"

// adminEnv 是对着一个全新空库的子命令执行器。
type adminEnv struct {
	t   *testing.T
	cfg config
	db  *sql.DB
}

func newAdminEnv(t *testing.T) *adminEnv {
	t.Helper()
	db, name := testdb.Empty(t)
	parsed, err := mysql.ParseDSN(os.Getenv(testdb.DSNEnv))
	if err != nil {
		t.Fatal(err)
	}
	parsed.DBName = name
	return &adminEnv{t: t, cfg: config{mysqlDSN: parsed.FormatDSN()}, db: db}
}

// run 执行一条子命令，返回它写出的一行 JSON（解成 map）。
func (e *adminEnv) run(args string) (map[string]any, error) {
	e.t.Helper()
	var out bytes.Buffer
	if err := runAdmin(e.t.Context(), e.cfg, strings.Fields(args), &out); err != nil {
		return nil, err
	}
	var res map[string]any
	if err := json.Unmarshal(out.Bytes(), &res); err != nil {
		e.t.Fatalf("output is not one JSON object: %q", out.String())
	}
	return res, nil
}

func (e *adminEnv) mustRun(args string) map[string]any {
	e.t.Helper()
	res, err := e.run(args)
	if err != nil {
		e.t.Fatalf("%s: %v", args, err)
	}
	return res
}

func writeFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

const smallRules = `{
  "counters": [{"name": "user.order_cnt_1m", "kind": "count", "dim": "user", "scenes": ["order_submit"], "window": "1m", "buckets": 6}],
  "rules": [{"id": "r1", "scene": "order_submit", "expr": "user.order_cnt_1m > 5", "action": "verify", "reason": "R", "mode": "enforce"}]
}`

func TestAdminRulesCheck(t *testing.T) {
	// 不可达的库：证明 check 不碰库。
	cfg := config{mysqlDSN: "root:x@tcp(127.0.0.1:1)/nodb"}
	run := func(args string) (string, error) {
		var out bytes.Buffer
		err := runAdmin(t.Context(), cfg, strings.Fields(args), &out)
		return out.String(), err
	}

	t.Run("default rule set is ok", func(t *testing.T) {
		out, err := run("rules check -file " + defaultRules)
		if err != nil {
			t.Fatal(err)
		}
		var res struct {
			OK       bool `json:"ok"`
			Rules    int  `json:"rules"`
			Counters int  `json:"counters"`
			Bytes    int  `json:"bytes"`
		}
		if err := json.Unmarshal([]byte(out), &res); err != nil {
			t.Fatalf("output %q: %v", out, err)
		}
		if !res.OK || res.Rules == 0 || res.Counters == 0 || res.Bytes == 0 {
			t.Errorf("result %+v", res)
		}
	})

	tests := []struct {
		name string
		file string // 内容；为空表示不给 -file
		args string
	}{
		{name: "broken expression", file: strings.Replace(smallRules, "user.order_cnt_1m > 5", "user.order_cnt_1m >", 1)},
		{name: "unknown feature", file: strings.Replace(smallRules, "user.order_cnt_1m > 5", "no.such.feature > 5", 1)},
		{name: "not JSON", file: "{not json"},
		{name: "unknown member", file: `{"counters": [], "rules": [], "extra": 1}`},
		{name: "duplicate rule id", file: strings.Replace(smallRules, `"rules": [`, `"rules": [{"id": "r1", "scene": "pay", "expr": "true", "action": "verify", "reason": "R", "mode": "enforce"},`, 1)},
		{name: "missing -file", args: "rules check"},
		{name: "file does not exist", args: "rules check -file /no/such/file.json"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := tt.args
			if tt.file != "" {
				args = "rules check -file " + writeFile(t, "r.json", tt.file)
			}
			out, err := run(args)
			if err == nil {
				t.Fatalf("accepted, output %q", out)
			}
			if out != "" {
				t.Errorf("wrote %q on failure", out)
			}
		})
	}
}

func TestAdminRulesPublishActivateShow(t *testing.T) {
	e := newAdminEnv(t)
	v2 := strings.Replace(smallRules, `"id": "r1"`, `"id": "r2"`, 1)
	f1 := writeFile(t, "v1.json", smallRules)
	f2 := writeFile(t, "v2.json", v2)

	if got := e.mustRun("rules publish -file " + f1 + " -note first")["version"]; got != 1.0 {
		t.Fatalf("first publish = %v", got)
	}
	if got := e.mustRun("rules publish -file " + f2)["version"]; got != 2.0 {
		t.Fatalf("second publish = %v", got)
	}
	show := func() (float64, string) {
		res := e.mustRun("rules show")
		return res["version"].(float64), res["content"].(string)
	}
	if v, content := show(); v != 2 || content != v2 {
		t.Errorf("show after publish: version %v, content matches v2 %v", v, content == v2)
	}
	var note string
	if err := e.db.QueryRowContext(t.Context(), `SELECT note FROM rule_set WHERE version = 1`).Scan(&note); err != nil || note != "first" {
		t.Errorf("note = %q, %v", note, err)
	}

	// 回滚到 1，内容是 v1 原文。
	if got := e.mustRun("rules activate -version 1")["version"]; got != 1.0 {
		t.Errorf("activate output %v", got)
	}
	if v, content := show(); v != 1 || content != smallRules {
		t.Errorf("show after rollback: version %v, content matches v1 %v", v, content == smallRules)
	}
	// 回滚不新增版本。
	var n int
	if err := e.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM rule_set`).Scan(&n); err != nil || n != 2 {
		t.Errorf("rule_set rows = %d, %v", n, err)
	}

	for name, args := range map[string]string{
		"activate missing version": "rules activate -version 99",
		"activate zero":            "rules activate -version 0",
		"activate no flag":         "rules activate",
		"publish broken file":      "rules publish -file " + writeFile(t, "bad.json", "{"),
		"publish no file":          "rules publish",
	} {
		if _, err := e.run(args); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// 失败的操作不改变生效的版本，也不留下版本。
	if v, _ := show(); v != 1 {
		t.Errorf("active version %v after failed commands", v)
	}
	if err := e.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM rule_set`).Scan(&n); err != nil || n != 2 {
		t.Errorf("rule_set rows = %d after failed publishes, %v", n, err)
	}
}

func TestAdminRulesShowEmpty(t *testing.T) {
	e := newAdminEnv(t)
	if res, err := e.run("rules show"); err == nil {
		t.Errorf("show with nothing published returned %v", res)
	}
}

func TestAdminList(t *testing.T) {
	e := newAdminEnv(t)
	row := func(dim, value string) (typ, status int, reason string, hasExpiry bool, found bool) {
		t.Helper()
		var exp sql.NullTime
		err := e.db.QueryRowContext(t.Context(),
			`SELECT list_type, status, reason, expire_at FROM list_entry WHERE dim = ? AND value = ?`, dim, value).
			Scan(&typ, &status, &reason, &exp)
		if err == sql.ErrNoRows {
			return 0, 0, "", false, false
		}
		if err != nil {
			t.Fatal(err)
		}
		return typ, status, reason, exp.Valid, true
	}

	e.mustRun("list put -dim device -value dev-1 -type black -reason fraud")
	if typ, status, reason, exp, found := row("2", "dev-1"); !found || typ != 1 || status != 1 || reason != "fraud" || exp {
		t.Errorf("row after put: type %d status %d reason %q expiry %v found %v", typ, status, reason, exp, found)
	}
	// 同一个键再 put 是改类型。
	e.mustRun("list put -dim device -value dev-1 -type grey")
	if typ, _, reason, _, _ := row("2", "dev-1"); typ != 3 || reason != "" {
		t.Errorf("row after re-put: type %d reason %q", typ, reason)
	}
	// 同一个值在不同维度是不同的键。
	e.mustRun("list put -dim user -value dev-1 -type white")
	if typ, _, _, _, found := row("1", "dev-1"); !found || typ != 2 {
		t.Errorf("user row: type %d found %v", typ, found)
	}

	if res := e.mustRun("list remove -dim device -value dev-1"); res["found"] != true {
		t.Errorf("remove = %v", res)
	}
	if _, status, _, _, found := row("2", "dev-1"); !found || status != 2 {
		t.Errorf("row after remove: status %d found %v (the row must stay, marked removed)", status, found)
	}
	if res := e.mustRun("list remove -dim device -value dev-1"); res["found"] != false {
		t.Errorf("second remove = %v", res)
	}
	if res := e.mustRun("list remove -dim ip -value 9.9.9.9"); res["found"] != false {
		t.Errorf("remove of an unknown key = %v", res)
	}
	// 移除之后再放回来：重新生效。
	e.mustRun("list put -dim device -value dev-1 -type black")
	if typ, status, _, _, _ := row("2", "dev-1"); typ != 1 || status != 1 {
		t.Errorf("row after put-back: type %d status %d", typ, status)
	}

	bad := map[string]string{
		"bad dim":       "list put -dim planet -value x -type black",
		"bad type":      "list put -dim ip -value 1.1.1.1 -type red",
		"no dim":        "list put -value x -type black",
		"no type":       "list put -dim ip -value x",
		"empty value":   "list put -dim ip -type black",
		"negative ttl":  "list put -dim ip -value x -type black -ttl -1h",
		"bad ttl":       "list put -dim ip -value x -type black -ttl soon",
		"remove no dim": "list remove -value x",
		"remove bad":    "list remove -dim planet -value x",
	}
	for name, args := range bad {
		if _, err := e.run(args); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	var n int
	if err := e.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM list_entry`).Scan(&n); err != nil || n != 2 {
		t.Errorf("list_entry rows = %d after rejected commands, %v", n, err)
	}
}

func TestAdminListTTL(t *testing.T) {
	e := newAdminEnv(t)
	e.mustRun("list put -dim ip -value 5.5.5.5 -type black -ttl 1h")
	var secs int
	err := e.db.QueryRowContext(t.Context(),
		`SELECT TIMESTAMPDIFF(SECOND, NOW(3), expire_at) FROM list_entry WHERE dim = 3 AND value = '5.5.5.5'`).Scan(&secs)
	if err != nil {
		t.Fatal(err)
	}
	if want := int(time.Hour / time.Second); secs < want-30 || secs > want+30 {
		t.Errorf("expire_at is %ds after the database's NOW(), want about %d", secs, want)
	}
	// 没给 -ttl 的不过期。
	e.mustRun("list put -dim ip -value 6.6.6.6 -type black")
	var isNull bool
	if err := e.db.QueryRowContext(t.Context(), `SELECT expire_at IS NULL FROM list_entry WHERE value = '6.6.6.6'`).Scan(&isNull); err != nil || !isNull {
		t.Errorf("expire_at null = %v, %v", isNull, err)
	}
}

func TestAdminUsage(t *testing.T) {
	// 这些都在连库之前就失败：用不可达的库证明。
	cfg := config{mysqlDSN: "root:x@tcp(127.0.0.1:1)/nodb"}
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"no args", nil, "usage"},
		{"one word", []string{"rules"}, "usage"},
		{"unknown command", []string{"rules", "delete"}, `unknown command "rules delete"`},
		{"unknown group", []string{"frobnicate", "now"}, `unknown command "frobnicate now"`},
		{"unknown flag", []string{"rules", "show", "-bogus"}, "usage"},
		{"stray argument", []string{"rules", "show", "extra"}, "unexpected argument"},
		{"missing flag value", []string{"list", "put", "-dim"}, "usage"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var out bytes.Buffer
			err := runAdmin(t.Context(), cfg, tt.args, &out)
			if err == nil {
				t.Fatal("accepted")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not contain %q", err, tt.want)
			}
			if !strings.Contains(err.Error(), "risk rules publish") {
				t.Errorf("error does not carry the usage text: %q", err)
			}
			if out.Len() != 0 {
				t.Errorf("wrote %q", out.String())
			}
		})
	}
}

func TestLoadConfigRuleRefreshInterval(t *testing.T) {
	t.Setenv("WORKER_ID", "")
	tests := []struct {
		name    string
		env     string
		want    time.Duration
		wantErr bool
	}{
		{"unset defaults to 1s", "", time.Second, false},
		{"valid", "250ms", 250 * time.Millisecond, false},
		{"valid minutes", "2m", 2 * time.Minute, false},
		{"not a duration", "soon", 0, true},
		{"missing unit", "5", 0, true},
		{"zero", "0s", 0, true},
		{"negative", "-1s", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("RULE_REFRESH_INTERVAL", tt.env)
			cfg, err := loadConfig()
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
			if err == nil && cfg.ruleRefreshInterval != tt.want {
				t.Errorf("interval = %v, want %v", cfg.ruleRefreshInterval, tt.want)
			}
		})
	}
}

// insertDecision 往 decision 表里写一条留痕。
func insertDecision(t *testing.T, db *sql.DB, id, user int64, at time.Time, orig riskv1.Decision, qty int64) {
	t.Helper()
	rec := &riskv1.DecisionRecord{
		DecisionId: id,
		Request:    &riskv1.DecideRequest{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, UserId: user},
		Decision:   orig,
		Features:   []*riskv1.Feature{{Name: "req.item_quantity", Value: &riskv1.Feature_IntValue{IntValue: qty}}},
		DecideTime: timestamppb.New(at),
	}
	blob, err := proto.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	testdb.MustExec(t, db, `INSERT INTO decision (decision_id, user_id, scene, decision, rule_set_version, degraded, decide_time, record)
		VALUES (?, ?, 1, ?, 1, 0, ?, ?)`, id, user, int32(orig), at, blob)
}

const replayRules = `{
  "counters": [],
  "rules": [{"id": "qty", "scene": "order_submit", "expr": "req.item_quantity > 10", "action": "reject", "reason": "QTY", "mode": "enforce"}]
}`

func TestAdminReplay(t *testing.T) {
	e := newAdminEnv(t)
	if err := mysqlx.Migrate(t.Context(), e.db, risk.Migrations, risk.MigrationsDir); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	insertDecision(t, e.db, 1, 9001, now.Add(-time.Hour), riskv1.Decision_DECISION_PASS, 20)
	insertDecision(t, e.db, 2, 101, now.Add(-time.Hour), riskv1.Decision_DECISION_PASS, 1)
	insertDecision(t, e.db, 3, 102, now.Add(-30*time.Hour), riskv1.Decision_DECISION_PASS, 20)
	f := writeFile(t, "r.json", replayRules)

	type rates struct {
		BlockRate      *float64 `json:"block_rate"`
		FalseBlockRate *float64 `json:"false_block_rate"`
	}
	type output struct {
		Scanned int64  `json:"scanned"`
		Scene   string `json:"scene"`
		Limit   int    `json:"limit"`
		Rules   []struct {
			ID   string `json:"id"`
			Mode string `json:"mode"`
			Hit  int64  `json:"hit"`
		} `json:"rules"`
		Changes struct {
			AsWritten struct {
				FromPass struct {
					ToReject int64 `json:"to_reject"`
				} `json:"from_pass"`
			} `json:"as_written"`
		} `json:"changes"`
		Labels *struct {
			Requests struct {
				AsWritten rates `json:"as_written"`
			} `json:"requests"`
		} `json:"labels"`
		Caveats []string `json:"caveats"`
	}
	run := func(args string) output {
		t.Helper()
		var out bytes.Buffer
		if err := runAdmin(t.Context(), e.cfg, strings.Fields(args), &out); err != nil {
			t.Fatalf("%s: %v", args, err)
		}
		var o output
		if err := json.Unmarshal(out.Bytes(), &o); err != nil {
			t.Fatalf("output %q: %v", out.String(), err)
		}
		return o
	}

	// 默认是最近 24 小时：30 小时前的那条不算。
	o := run("replay -file " + f + " -attack-users 9000-9999")
	if o.Scanned != 2 || o.Scene != "all" || len(o.Rules) != 1 || o.Rules[0].ID != "qty" || o.Rules[0].Mode != "enforce" ||
		o.Rules[0].Hit != 1 || o.Changes.AsWritten.FromPass.ToReject != 1 || len(o.Caveats) == 0 {
		t.Errorf("default range: %+v", o)
	}
	if o.Labels == nil || o.Labels.Requests.AsWritten.BlockRate == nil || *o.Labels.Requests.AsWritten.BlockRate != 1 ||
		o.Labels.Requests.AsWritten.FalseBlockRate == nil || *o.Labels.Requests.AsWritten.FalseBlockRate != 0 {
		t.Errorf("labels %+v", o.Labels)
	}
	if o := run("replay -file " + f + " -since 48h -scene order_submit -limit 10"); o.Scanned != 3 || o.Scene != "order_submit" || o.Limit != 10 || o.Labels != nil {
		t.Errorf("48h: %+v", o)
	}
	from, to := now.Add(-31*time.Hour).Format(time.RFC3339), now.Add(-29*time.Hour).Format(time.RFC3339)
	if o := run("replay -file " + f + " -from " + from + " -to " + to); o.Scanned != 1 {
		t.Errorf("from/to: %+v", o)
	}
	if o := run("replay -file " + f + " -from " + from); o.Scanned != 3 {
		t.Errorf("from only: %+v", o)
	}
	if o := run("replay -file " + f + " -scene pay"); o.Scanned != 0 || len(o.Rules) != 0 {
		t.Errorf("pay: %+v", o)
	}
}

func TestAdminReplayUsage(t *testing.T) {
	// 这些都在连库之前就失败：用不可达的库证明。编译不过的规则集也是。
	cfg := config{mysqlDSN: "root:x@tcp(127.0.0.1:1)/nodb"}
	good := writeFile(t, "r.json", replayRules)
	bad := writeFile(t, "bad.json", strings.Replace(replayRules, "req.item_quantity > 10", "no.such.feature > 10", 1))
	for name, args := range map[string]string{
		"no file":           "replay",
		"broken rule set":   "replay -file " + bad,
		"since and from":    "replay -file " + good + " -since 1h -from 2026-01-01T00:00:00Z",
		"negative since":    "replay -file " + good + " -since -1h",
		"to without from":   "replay -file " + good + " -to 2026-01-01T00:00:00Z",
		"bad from":          "replay -file " + good + " -from yesterday",
		"bad to":            "replay -file " + good + " -from 2026-01-01T00:00:00Z -to tomorrow",
		"empty range":       "replay -file " + good + " -from 2026-01-02T00:00:00Z -to 2026-01-01T00:00:00Z",
		"same from and to":  "replay -file " + good + " -from 2026-01-01T00:00:00Z -to 2026-01-01T00:00:00Z",
		"bad scene":         "replay -file " + good + " -scene refund",
		"bad attack users":  "replay -file " + good + " -attack-users 5-1",
		"zero limit":        "replay -file " + good + " -limit 0",
		"unknown flag":      "replay -file " + good + " -bogus",
		"stray argument":    "replay -file " + good + " extra",
		"unreachable mysql": "replay -file " + good,
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			err := runAdmin(t.Context(), cfg, strings.Fields(args), &out)
			if err == nil {
				t.Fatal("accepted")
			}
			if out.Len() != 0 {
				t.Errorf("wrote %q", out.String())
			}
			if reachedDB := strings.Contains(err.Error(), "open mysql"); reachedDB != (name == "unreachable mysql") {
				t.Errorf("error %q: reached the database %v", err, reachedDB)
			}
		})
	}
}
