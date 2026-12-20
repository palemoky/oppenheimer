package main

import (
	"bytes"
	"database/sql"
	"encoding/json/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/palemoky/oppenheimer/pkg/testdb"
	"github.com/palemoky/oppenheimer/services/coupon/internal/rule"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

func TestParseTemplate(t *testing.T) {
	got, err := parseTemplate(strings.Fields(
		"-title 8折 -kind percent -pay-rate-bps 8000 -max-discount 5000 -threshold 100 -scope skus -skus 1,2,3 -valid-days 7"))
	if err != nil {
		t.Fatal(err)
	}
	want := rule.Rule{Kind: rule.KindPercent, Currency: "CNY", Threshold: 100, PayRateBps: 8000, MaxDiscount: 5000, Scope: rule.ScopeSKUs}
	r := got.Rule
	if got.Title != "8折" || got.ValidDays != 7 || !got.ValidFrom.IsZero() ||
		r.Kind != want.Kind || r.Currency != want.Currency || r.Threshold != want.Threshold || r.PayRateBps != want.PayRateBps ||
		r.MaxDiscount != want.MaxDiscount || r.Scope != want.Scope || len(r.SKUIDs) != 3 || r.SKUIDs[2] != 3 {
		t.Errorf("unexpected template: %+v", got)
	}

	// 固定有效期：带时区的时刻换成 UTC。
	got, err = parseTemplate(strings.Fields(
		"-title t -kind threshold -threshold 10000 -face 2000 -scope merchant -merchant 7 -valid-from 2026-12-01T08:00:00+08:00 -valid-until 2027-01-01T00:00:00Z"))
	if err != nil {
		t.Fatal(err)
	}
	if !got.ValidFrom.Equal(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)) || got.ValidFrom.Location() != time.UTC ||
		got.ValidDays != 0 || got.Rule.MerchantID != 7 || got.Rule.Scope != rule.ScopeMerchant {
		t.Errorf("unexpected template: %+v", got)
	}

	for name, args := range map[string]string{
		"no title":                  "-kind fixed -face 100 -valid-days 7",
		"no kind":                   "-title t -face 100 -valid-days 7",
		"unknown kind":              "-title t -kind bogo -face 100 -valid-days 7",
		"unknown scope":             "-title t -kind fixed -face 100 -scope city -valid-days 7",
		"rule not self-consistent":  "-title t -kind threshold -threshold 100 -face 100 -valid-days 7",
		"bad sku list":              "-title t -kind fixed -face 100 -scope skus -skus 1,x -valid-days 7",
		"pay rate out of range":     "-title t -kind percent -pay-rate-bps 10000 -valid-days 7",
		"no validity":               "-title t -kind fixed -face 100",
		"both kinds of validity":    "-title t -kind fixed -face 100 -valid-days 7 -valid-from 2026-12-01T00:00:00Z -valid-until 2027-01-01T00:00:00Z",
		"half a validity period":    "-title t -kind fixed -face 100 -valid-from 2026-12-01T00:00:00Z",
		"validity period backwards": "-title t -kind fixed -face 100 -valid-from 2027-01-01T00:00:00Z -valid-until 2026-12-01T00:00:00Z",
		"not a time":                "-title t -kind fixed -face 100 -valid-from yesterday -valid-until tomorrow",
		"stray argument":            "-title t -kind fixed -face 100 -valid-days 7 extra",
		"unknown flag":              "-title t -kind fixed -face 100 -valid-days 7 -stackable",
	} {
		if _, err := parseTemplate(strings.Fields(args)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestParseBatch(t *testing.T) {
	now := time.Date(2026, 12, 19, 8, 0, 0, 0, time.UTC)
	mk, err := parseBatch(strings.Fields("-template 3 -total 1000"))
	if err != nil {
		t.Fatal(err)
	}
	b, err := mk(now)
	if err != nil {
		t.Fatal(err)
	}
	// 默认：每人一张，从现在起领一天。
	if b.TemplateID != 3 || b.Total != 1000 || b.PerUserLimit != 1 || !b.ClaimFrom.Equal(now) || !b.ClaimUntil.Equal(now.Add(24*time.Hour)) {
		t.Errorf("unexpected batch: %+v", b)
	}
	mk, err = parseBatch(strings.Fields("-template 3 -total 5 -per-user 2 -claim-from 2026-12-20T00:00:00Z -claim-until 2026-12-20T01:00:00Z"))
	if err != nil {
		t.Fatal(err)
	}
	if b, err = mk(now); err != nil || b.PerUserLimit != 2 || b.ClaimUntil.Sub(b.ClaimFrom) != time.Hour {
		t.Errorf("unexpected batch: %+v, %v", b, err)
	}

	for name, args := range map[string]string{
		"no template":    "-total 10",
		"no total":       "-template 3",
		"zero per user":  "-template 3 -total 10 -per-user 0",
		"stray argument": "-template 3 -total 10 extra",
	} {
		if _, err := parseBatch(strings.Fields(args)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	for name, args := range map[string]string{
		"window backwards": "-template 3 -total 10 -claim-from 2026-12-20T01:00:00Z -claim-until 2026-12-20T00:00:00Z",
		"not a time":       "-template 3 -total 10 -claim-until soon",
	} {
		mk, err := parseBatch(strings.Fields(args))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err := mk(now); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// emptyDatabases 建三个全新的空库（一个全局库、两个分片库），返回指向它们的配置和连接池。
func emptyDatabases(t *testing.T) (config, *sql.DB, []*sql.DB) {
	t.Helper()
	dsn := func(name string) string {
		parsed, err := mysql.ParseDSN(os.Getenv(testdb.DSNEnv))
		if err != nil {
			t.Fatal(err)
		}
		parsed.DBName = name
		return parsed.FormatDSN()
	}
	global, name := testdb.Empty(t)
	cfg := config{mysqlDSN: dsn(name)}
	var shards []*sql.DB
	for range 2 {
		db, name := testdb.Empty(t)
		shards = append(shards, db)
		cfg.shardDSNs = append(cfg.shardDSNs, dsn(name))
	}
	return cfg, global, shards
}

// 两个子命令对着真的库走一遍：建模板，再用它建批次；批次指向不存在的模板时拒绝。
func TestAdminCommands(t *testing.T) {
	// 全新的空库：一个全局库、两个分片库。子命令自己连它们、自己跑迁移。
	cfg, db, shards := emptyDatabases(t)

	run := func(args string) (map[string]int64, error) {
		var out bytes.Buffer
		if err := runAdmin(t.Context(), cfg, strings.Fields(args), &out); err != nil {
			return nil, err
		}
		var res map[string]int64
		if err := json.Unmarshal(out.Bytes(), &res); err != nil {
			t.Fatalf("output is not JSON: %q", out.String())
		}
		return res, nil
	}
	tmpl, err := run("template -title 满100减20 -kind threshold -threshold 10000 -face 2000 -valid-days 30")
	if err != nil || tmpl["template_id"] <= 0 {
		t.Fatalf("template: %v, %v", tmpl, err)
	}
	batch, err := run("batch -template 1 -total 500 -per-user 2")
	if err != nil || batch["batch_id"] <= 0 {
		t.Fatalf("batch: %v, %v", batch, err)
	}
	st, err := store.New(db, shards)
	if err != nil {
		t.Fatal(err)
	}
	got, found, err := st.GetTemplate(t.Context(), tmpl["template_id"])
	if err != nil || !found || got.Title != "满100减20" || got.Rule.FaceValue != 2000 || got.ValidDays != 30 {
		t.Errorf("stored template: %+v, found %v, err %v", got, found, err)
	}
	b, found, err := st.GetBatch(t.Context(), batch["batch_id"])
	if err != nil || !found || b.Total != 500 || b.PerUserLimit != 2 || b.Allocated != 0 {
		t.Errorf("stored batch: %+v, found %v, err %v", b, found, err)
	}

	// expire：库里放两张券，一张昨天到期、一张明天到期，都标着可用。只有前一张被收走。
	// 用户 7 在 slot 7 上，slot 7 在 1 号分片库里；券号的基因和用户一样。
	coupons := []int64{9000<<8 | 7, 9001<<8 | 7}
	for i, until := range []string{"NOW(6) - INTERVAL 1 DAY", "NOW(6) + INTERVAL 1 DAY"} {
		testdb.MustExec(t, shards[1], `INSERT INTO user_coupon_7 (user_coupon_id, user_id, batch_id, template_id, status, valid_from, valid_until, claim_key)
			VALUES (?, 7, 1, 1, 1, NOW(6) - INTERVAL 2 DAY, `+until+`, ?)`, coupons[i], "k"+strconv.Itoa(i))
	}
	expired, err := run("expire")
	if err != nil || expired["expired"] != 1 {
		t.Fatalf("expire: %v, %v", expired, err)
	}
	if c, found, err := st.GetUserCoupon(t.Context(), 7, coupons[0]); err != nil || !found || c.Status != store.CouponExpired {
		t.Errorf("coupon 9000 after expire: %+v, found %v, err %v", c, found, err)
	}
	if c, found, err := st.GetUserCoupon(t.Context(), 7, coupons[1]); err != nil || !found || c.Status != store.CouponAvailable {
		t.Errorf("coupon 9001 after expire: %+v, found %v, err %v", c, found, err)
	}
	if again, err := run("expire"); err != nil || again["expired"] != 0 {
		t.Errorf("second expire: %v, %v", again, err)
	}
	if _, err := run("expire now"); err == nil {
		t.Error("expire with an argument was accepted")
	}

	if _, err := run("batch -template 999 -total 5"); err == nil {
		t.Error("a batch for a missing template was accepted")
	}
	if _, err := run("refund"); err == nil {
		t.Error("an unknown subcommand was accepted")
	}
}

// 层可以显式给；不给时限一个商家的券是店铺券，其余是平台券。层和适用范围是两回事，所以两者可以不一致。
func TestParseTemplateLayer(t *testing.T) {
	base := []string{"-title", "x", "-kind", "fixed", "-face", "500", "-valid-days", "7"}
	tests := []struct {
		args      []string
		layer     rule.Layer
		exclusive bool
	}{
		{nil, rule.LayerPlatform, false},
		{[]string{"-scope", "merchant", "-merchant", "7"}, rule.LayerShop, false},
		{[]string{"-scope", "skus", "-skus", "1,2"}, rule.LayerPlatform, false},
		{[]string{"-scope", "skus", "-skus", "1,2", "-layer", "shop"}, rule.LayerShop, false},
		{[]string{"-scope", "merchant", "-merchant", "7", "-layer", "platform", "-exclusive"}, rule.LayerPlatform, true},
	}
	for _, tt := range tests {
		got, err := parseTemplate(append(slices.Clone(base), tt.args...))
		if err != nil {
			t.Fatalf("%v: %v", tt.args, err)
		}
		if got.Layer != tt.layer || got.Exclusive != tt.exclusive {
			t.Errorf("%v: layer %d exclusive %v, want %d %v", tt.args, got.Layer, got.Exclusive, tt.layer, tt.exclusive)
		}
	}
	if _, err := parseTemplate(append(slices.Clone(base), "-layer", "both")); err == nil {
		t.Error("-layer both was accepted")
	}
}
