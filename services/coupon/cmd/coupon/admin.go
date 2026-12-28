package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/services/coupon/internal/rule"
	"github.com/palemoky/oppenheimer/services/coupon/internal/service"
	"github.com/palemoky/oppenheimer/services/coupon/internal/store"
)

const adminUsage = `usage:
  coupon                        run the service
  coupon template [flags]       create a coupon template, print {"template_id":N}
  coupon batch [flags]          create a coupon batch, print {"batch_id":N}
  coupon expire                 mark coupons past their validity as EXPIRED, print {"expired":N}
  coupon migrate-shards [-truncate]
                                move the pre-sharding coupon data from the global database into the shard
                                databases, then rename the legacy tables to moved_*; stop every coupon replica first

The subcommands use the global database named by MYSQL_DSN and the shard databases named by
MYSQL_SHARD_DSNS, and apply migrations first.
Run "coupon template -h" or "coupon batch -h" for the flags`

// runAdmin 执行建模板、建批次的子命令。结果是一行 JSON，写到 out。
//
// 模板建好之后不能改（用户手里的券按模板读规则），所以没有修改和删除的命令：要换规则就再建一个。
func runAdmin(ctx context.Context, cfg config, args []string, out io.Writer) error {
	var build func(context.Context, *store.Store, time.Time) (any, error)
	// migrate 不为 nil 时这是 migrate-shards：它要直接用各个库，不经过 store。
	var migrate func(context.Context, *databases) (any, error)
	switch args[0] {
	case "template":
		t, err := parseTemplate(args[1:])
		if err != nil {
			return err
		}
		build = func(ctx context.Context, st *store.Store, _ time.Time) (any, error) {
			id, err := st.CreateTemplate(ctx, t)
			return map[string]int64{"template_id": id}, err
		}
	case "batch":
		parse, err := parseBatch(args[1:])
		if err != nil {
			return err
		}
		build = func(ctx context.Context, st *store.Store, now time.Time) (any, error) {
			b, err := parse(now)
			if err != nil {
				return nil, err
			}
			if _, found, err := st.GetTemplate(ctx, b.TemplateID); err != nil {
				return nil, err
			} else if !found {
				return nil, fmt.Errorf("template %d does not exist", b.TemplateID)
			}
			id, err := st.CreateBatch(ctx, b)
			return map[string]int64{"batch_id": id}, err
		}
	case "expire":
		if len(args) > 1 {
			return fmt.Errorf("expire takes no arguments\n%s", adminUsage)
		}
		// 和服务里的循环是同一个函数、同一把互斥锁：服务正在做的时候这里报错。一直做到没有剩的。
		build = func(ctx context.Context, st *store.Store, _ time.Time) (any, error) {
			svc := service.New(st, nil, slog.New(slog.NewJSONHandler(os.Stderr, nil)))
			total := 0
			for {
				res, err := svc.ExpireRound(ctx, service.SweepConfig{})
				if err != nil {
					return nil, err
				}
				if res.Skipped {
					return nil, errors.New("another instance is running the expiry job, try again")
				}
				total += res.Expired
				if !res.More {
					return map[string]int{"expired": total}, nil
				}
			}
		}
	case "migrate-shards":
		truncate, err := parseMigrateShards(args[1:])
		if err != nil {
			return err
		}
		migrate = func(ctx context.Context, dbs *databases) (any, error) { return migrateShards(ctx, dbs, truncate) }
	default:
		return fmt.Errorf("unknown subcommand %q\n%s", args[0], adminUsage)
	}

	dbs, err := openDatabases(ctx, cfg)
	if err != nil {
		return err
	}
	defer dbs.Close()
	var res any
	if migrate != nil {
		res, err = migrate(ctx, dbs)
	} else {
		res, err = build(ctx, dbs.store, time.Now().UTC())
	}
	if err != nil {
		return err
	}
	line, err := json.Marshal(res)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "%s\n", line)
	return err
}

// parseTemplate 把 template 子命令的参数变成一个模板，规则不自洽时报错。金额的单位是分。
func parseTemplate(args []string) (store.Template, error) {
	fs := flag.NewFlagSet("coupon template", flag.ContinueOnError)
	var (
		title     = fs.String("title", "", "name shown to users (required)")
		kind      = fs.String("kind", "", "threshold (spend X, get Y off), percent, or fixed (Y off, no minimum) (required)")
		currency  = fs.String("currency", "CNY", "ISO 4217 currency code")
		threshold = fs.Int64("threshold", 0, "minimum covered amount in cents; required for threshold, optional for percent")
		face      = fs.Int64("face", 0, "amount off in cents; for threshold and fixed")
		payRate   = fs.Int("pay-rate-bps", 0, "share the buyer pays, in basis points (8000 = 20% off); for percent")
		maxOff    = fs.Int64("max-discount", 0, "cap on the amount off in cents; for percent, 0 = no cap")
		scope     = fs.String("scope", "all", "all, merchant, or skus")
		merchant  = fs.Int64("merchant", 0, "merchant id; for -scope merchant")
		skus      = fs.String("skus", "", "comma-separated SKU ids; for -scope skus")
		from      = fs.String("valid-from", "", "start of the validity period, RFC 3339 (with -valid-until)")
		until     = fs.String("valid-until", "", "end of the validity period (exclusive), RFC 3339")
		days      = fs.Int("valid-days", 0, "valid for this many days after claiming (instead of -valid-from/-valid-until)")
		layer     = fs.String("layer", "", "shop or platform: an order uses at most one coupon per layer, shop first (default: shop for -scope merchant, else platform)")
		exclusive = fs.Bool("exclusive", false, "the coupon cannot be combined with any other coupon")
	)
	if err := fs.Parse(args); err != nil {
		return store.Template{}, err
	}
	if fs.NArg() > 0 {
		return store.Template{}, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	if *title == "" || len(*title) > 64 {
		return store.Template{}, errors.New("-title is required, at most 64 bytes")
	}
	if *payRate < 0 || *payRate > 9999 {
		return store.Template{}, errors.New("-pay-rate-bps must be between 1 and 9999")
	}
	t := store.Template{Title: *title, Rule: rule.Rule{
		Currency: *currency, Threshold: *threshold, FaceValue: *face,
		PayRateBps:  int32(*payRate), //nolint:gosec // 上面限制在 0 到 9999
		MaxDiscount: *maxOff, MerchantID: *merchant,
	}}
	switch *kind {
	case "threshold":
		t.Rule.Kind = rule.KindThreshold
	case "percent":
		t.Rule.Kind = rule.KindPercent
	case "fixed":
		t.Rule.Kind = rule.KindFixed
	default:
		return store.Template{}, fmt.Errorf("-kind must be threshold, percent or fixed, got %q", *kind)
	}
	switch *scope {
	case "all":
		t.Rule.Scope = rule.ScopeAll
	case "merchant":
		t.Rule.Scope = rule.ScopeMerchant
	case "skus":
		t.Rule.Scope = rule.ScopeSKUs
	default:
		return store.Template{}, fmt.Errorf("-scope must be all, merchant or skus, got %q", *scope)
	}
	for _, s := range splitList(*skus) {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return store.Template{}, fmt.Errorf("-skus: %q is not an integer", s)
		}
		t.Rule.SKUIDs = append(t.Rule.SKUIDs, id)
	}
	if err := t.Rule.Validate(); err != nil {
		return store.Template{}, fmt.Errorf("invalid rule: %w", err)
	}
	// 层和适用范围是两回事（一张限 SKU 的券可以是店铺出的也可以是平台出的），所以可以显式给；
	// 不给时按最常见的情形：限一个商家的是店铺券，其余是平台券。
	t.Exclusive = *exclusive
	switch *layer {
	case "shop":
		t.Layer = rule.LayerShop
	case "platform":
		t.Layer = rule.LayerPlatform
	case "":
		t.Layer = rule.LayerPlatform
		if t.Rule.Scope == rule.ScopeMerchant {
			t.Layer = rule.LayerShop
		}
	default:
		return store.Template{}, fmt.Errorf("-layer must be shop or platform, got %q", *layer)
	}

	switch {
	case *days > 0 && *from == "" && *until == "":
		if *days > 3650 {
			return store.Template{}, errors.New("-valid-days must be at most 3650")
		}
		t.ValidDays = int32(*days) //nolint:gosec // 上面限制在 1 到 3650
	case *days == 0 && *from != "" && *until != "":
		var err error
		if t.ValidFrom, err = time.Parse(time.RFC3339, *from); err != nil {
			return store.Template{}, fmt.Errorf("-valid-from: %w", err)
		}
		if t.ValidUntil, err = time.Parse(time.RFC3339, *until); err != nil {
			return store.Template{}, fmt.Errorf("-valid-until: %w", err)
		}
		if !t.ValidFrom.Before(t.ValidUntil) {
			return store.Template{}, errors.New("-valid-from must be before -valid-until")
		}
		t.ValidFrom, t.ValidUntil = t.ValidFrom.UTC(), t.ValidUntil.UTC()
	default:
		return store.Template{}, errors.New("give either -valid-days, or both -valid-from and -valid-until")
	}
	return t, nil
}

// parseBatch 解析 batch 子命令的参数。领取时间的默认值依赖“现在”，所以返回一个拿到时刻之后才出结果的函数。
func parseBatch(args []string) (func(now time.Time) (store.Batch, error), error) {
	fs := flag.NewFlagSet("coupon batch", flag.ContinueOnError)
	var (
		template = fs.Int64("template", 0, "template id (required)")
		total    = fs.Int64("total", 0, "number of coupons in the batch (required)")
		perUser  = fs.Int("per-user", 1, "how many one user may claim")
		from     = fs.String("claim-from", "", "start of the claim window, RFC 3339 (default: now)")
		until    = fs.String("claim-until", "", "end of the claim window (exclusive), RFC 3339 (default: 24h after the start)")
		gated    = fs.Bool("gated", false, "claim through the Redis gate and land in batches (claim v2) instead of one transaction per claim")
	)
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	switch {
	case *template <= 0:
		return nil, errors.New("-template is required")
	case *total <= 0:
		return nil, errors.New("-total must be positive")
	case *perUser <= 0 || *perUser > 1000:
		return nil, errors.New("-per-user must be between 1 and 1000")
	}
	return func(now time.Time) (store.Batch, error) {
		b := store.Batch{
			TemplateID: *template, Total: *total,
			PerUserLimit: int32(*perUser), //nolint:gosec // 上面限制在 1 到 1000
			ClaimFrom:    now,
			Gated:        *gated,
		}
		var err error
		if *from != "" {
			if b.ClaimFrom, err = time.Parse(time.RFC3339, *from); err != nil {
				return store.Batch{}, fmt.Errorf("-claim-from: %w", err)
			}
		}
		b.ClaimUntil = b.ClaimFrom.Add(24 * time.Hour)
		if *until != "" {
			if b.ClaimUntil, err = time.Parse(time.RFC3339, *until); err != nil {
				return store.Batch{}, fmt.Errorf("-claim-until: %w", err)
			}
		}
		if !b.ClaimFrom.Before(b.ClaimUntil) {
			return store.Batch{}, errors.New("-claim-from must be before -claim-until")
		}
		b.ClaimFrom, b.ClaimUntil = b.ClaimFrom.UTC(), b.ClaimUntil.UTC()
		return b, nil
	}, nil
}

// splitList 按逗号切分并去掉空白和空项。
func splitList(s string) []string {
	var out []string
	for part := range strings.SplitSeq(s, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
