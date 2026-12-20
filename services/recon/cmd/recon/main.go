// Command recon 是对账工具：在系统运行中比对几份应当一致的数据，定位到不一致的行（设计文档 1d 第 7 节，ADR-0022）。
//
// 环境变量（只有被选中的对账对象用到的库才是必填的）：
//
//	MYSQL_DSNS           必填，订单库的主库，逗号分隔，与 order 服务相同
//	MYSQL_REPLICA_DSNS   可选，与 MYSQL_DSNS 一一对应的从库；配了就从从库读订单（replica 必填）
//	ARCHIVE_DSN          可选，冷库；配了各对的订单侧包含已归档的订单（archive 必填）
//	MERCHANT_INDEX_DSNS  index 必填，商家索引库，逗号分隔，与 orderindex 相同
//	PAYMENT_DSN          payment、refund 必填
//	INVENTORY_DSN        stock 必填
//	LOCATION_DSN         dispatch 必填（location 的库；这一对不在默认的几对里，要带 -since 或 -from 跑，见 recon.PairDispatch）
//	COUPON_DSN           coupon 必填（coupon 的全局库 coupon_db：模板、批次、各 slot 的配额账；这一对不在默认的几对里。
//	                     除了两个比对，还核对批次的配额、每个 slot 和每人的已领数，见 recon.CheckCouponCounts）
//	COUPON_SHARD_DSNS    coupon 必填，coupon 的分片库，逗号分隔，第 i 个是 coupon_db_i，与 coupon 服务的 MYSQL_SHARD_DSNS 相同；
//	                     个数要是合法的布局（2 的幂，不超过 slot 数）。给了 COUPON_DSN 就必须给它
//	                     refund 可选：配了才有第三个比对（带券订单的退款在券服务里记了没有，读分片库），见 recon.PairRefund
//	COUPON_ADDR          coupon 带 -repair 时必填：券服务的 gRPC 地址，修复是调它的核销和释放，不直接写它的库
//
// 另有三种常驻的用法，结果报成指标：recon watch-totals 按笔数和金额核对支付和订单两边（见 watch.go）；
// recon watch-stock 核对库存的计数对不对得上流水（见 watch_stock.go）；
// recon watch-changes 跟着 CDC 的变更核对派生数据（见 watch_changes.go）。
//
// 报告的文本打到标准输出，日志（JSON）打到标准错误。
// 退出码：0 没有差异；1 有确认的差异（修复之后仍有的也算）；2 参数或运行错误。
package main

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"syscall"
	"time"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	"github.com/palemoky/oppenheimer/pkg/grpcx"
	"github.com/palemoky/oppenheimer/pkg/idgen"
	"github.com/palemoky/oppenheimer/pkg/logx"
	"github.com/palemoky/oppenheimer/pkg/merkle"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/sharding"
	"github.com/palemoky/oppenheimer/pkg/sharding/shardmeta"
	"github.com/palemoky/oppenheimer/services/recon/internal/recon"
)

// reconReadTimeout 关掉连接池兜底的读超时（mysqlx.Config.ReadTimeout，默认 60 秒）：对账有合法的大查询
// （全量时按范围算校验和），不能被当成“服务端不应答”。对端整个没了仍然由 keepalive 在十来秒内发现（ADR-0056）。
const reconReadTimeout = -1

const (
	serviceName = "recon"
	// connectTimeout 是连上全部库的时限。
	connectTimeout = 30 * time.Second
	// couponCallTimeout 是修复时调一次券服务的时限。对账是离线的工具，不在下单的调用链上，给得宽一些。
	couponCallTimeout = 5 * time.Second

	exitClean = 0
	exitDiff  = 1
	exitError = 2
)

type options struct {
	pairs    []string
	pairsSet bool
	settle   time.Duration
	since    time.Duration
	// from、to 是按绝对时刻给的窗口（零值表示没给）。和 -since 不能同时用；给了 -to 就不再用 -settle。
	from, to      time.Time
	recheck       time.Duration
	maxRows       uint64
	mode          recon.Mode
	repair        bool
	snapshotOut   string
	against       string
	jsonPath      string
	maxExamples   int
	dbConcurrency int
	timeout       time.Duration
}

func main() {
	logger := logx.New(serviceName, os.Stderr, logx.LevelFromEnv())
	slog.SetDefault(logger)

	// watch-totals 是常驻的另一种用法（钱的笔数和金额，见 watch.go），参数和一次性的对账完全不同，单独解析。
	if len(os.Args) > 1 && os.Args[1] == watchTotalsCommand {
		os.Exit(watchTotals(logger, os.Args[2:]))
	}
	// watch-stock 也是常驻的（库存的计数对流水，见 watch_stock.go）。
	if len(os.Args) > 1 && os.Args[1] == watchStockCommand {
		os.Exit(watchStock(logger, os.Args[2:]))
	}

	// watch-changes 也是常驻的（跟着 CDC 的变更核对派生数据，见 watch_changes.go）。
	if len(os.Args) > 1 && os.Args[1] == watchChangesCommand {
		os.Exit(watchChanges(logger, os.Args[2:]))
	}

	opts, err := parseFlags(os.Args[1:])
	if err != nil {
		logger.Error("bad arguments", "error", err)
		os.Exit(exitError)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	if opts.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.timeout)
		defer cancel()
	}
	code, err := run(ctx, logger, opts, os.Stdout)
	stop()
	if err != nil {
		logger.Error("recon failed", "error", err)
		code = exitError
	}
	os.Exit(code) //nolint:gocritic // stop 已经调用；cancel 只是释放计时器，进程退出时无所谓
}

func parseFlags(args []string) (options, error) {
	var (
		o     options
		pairs string
		mode  string
	)
	fs := flag.NewFlagSet(serviceName, flag.ContinueOnError)
	fs.StringVar(&pairs, "pairs", "replica,index,payment,stock", "comma separated pairs to compare: "+strings.Join(recon.PairNames, ", ")+" (archive, dispatch, coupon and refund must be given explicitly)")
	fs.DurationVar(&o.settle, "settle", 30*time.Minute, "compare only orders created before now minus this; 0 means no upper bound")
	fs.DurationVar(&o.since, "since", 0, "incremental run: compare only orders created within this long before now, e.g. 26h; 0 means no lower bound (full run). Not for the archive pair")
	var from, to string
	fs.StringVar(&from, "from", "", "compare only orders created at or after this instant (RFC 3339), e.g. the start of an experiment. Cannot be combined with -since. Not for the archive pair")
	fs.StringVar(&to, "to", "", "compare only orders created before this instant (RFC 3339); replaces -settle. The caller makes sure the data up to here has settled")
	fs.DurationVar(&o.recheck, "recheck", recon.DefaultRecheck, "wait this long and re-read the differences; 0 skips the recheck")
	fs.Uint64Var(&o.maxRows, "max-rows", recon.DefaultMaxRows, "compare row by row the differing nodes with at most this many rows on each side")
	fs.StringVar(&mode, "mode", string(recon.ModeTree), "tree (compare digests first) or full (read both sides entirely, the baseline)")
	fs.BoolVar(&o.repair, "repair", false, "repair the confirmed differences of repairable comparisons: the merchant index is rewritten from the orders; for coupon, redeem or release is replayed by the order's status (needs COUPON_ADDR)")
	fs.StringVar(&o.snapshotOut, "snapshot-out", "", "archive only: save the trees to this file instead of comparing")
	fs.StringVar(&o.against, "against", "", "archive only: compare against the trees saved in this file")
	fs.StringVar(&o.jsonPath, "json", "", "also write the report as JSON to this file")
	fs.IntVar(&o.maxExamples, "max-examples", recon.DefaultMaxExamples, "examples per class of difference in the report")
	fs.IntVar(&o.dbConcurrency, "db-concurrency", recon.DefaultDBConcurrency, "statements running at the same time on one database")
	fs.DurationVar(&o.timeout, "timeout", 0, "give up after this long; 0 means no limit (SIGINT always stops)")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "pairs" {
			o.pairsSet = true
		}
	})
	for p := range strings.SplitSeq(pairs, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		if !slices.Contains(recon.PairNames, p) {
			return o, fmt.Errorf("unknown pair %q", p)
		}
		if !slices.Contains(o.pairs, p) {
			o.pairs = append(o.pairs, p)
		}
	}
	var err error
	if o.from, err = parseInstant("from", from); err != nil {
		return o, err
	}
	if o.to, err = parseInstant("to", to); err != nil {
		return o, err
	}
	o.mode = recon.Mode(mode)
	if o.mode != recon.ModeTree && o.mode != recon.ModeFull {
		return o, fmt.Errorf("unknown mode %q", mode)
	}
	switch {
	case o.settle < 0, o.recheck < 0, o.timeout < 0, o.since < 0:
		return o, errors.New("-settle, -since, -recheck and -timeout must not be negative")
	case o.since > 0 && o.since <= o.settle:
		return o, errors.New("-since must be longer than -settle, otherwise the window is empty")
	case o.since > 0 && (slices.Contains(o.pairs, recon.PairArchive) || o.against != "" || o.snapshotOut != ""):
		return o, errors.New("-since cannot be used with the archive pair: a saved tree covers everything up to its bound")
	case !o.from.IsZero() && o.since > 0:
		return o, errors.New("-from and -since both set the lower bound; use one")
	case !o.from.IsZero() && !o.to.IsZero() && !o.from.Before(o.to):
		return o, errors.New("-from must be before -to, otherwise the window is empty")
	case !o.from.IsZero() && (slices.Contains(o.pairs, recon.PairArchive) || o.against != "" || o.snapshotOut != ""):
		return o, errors.New("-from cannot be used with the archive pair: a saved tree covers everything up to its bound")
	case o.since > 0 && !o.to.IsZero():
		return o, errors.New("-since is relative to now and -to is absolute; use -from with -to")
	case o.maxExamples <= 0, o.dbConcurrency <= 0, o.maxRows == 0:
		return o, errors.New("-max-examples, -db-concurrency and -max-rows must be positive")
	case o.snapshotOut != "" && o.against != "":
		return o, errors.New("-snapshot-out and -against cannot be used together")
	}
	if o.snapshotOut != "" || o.against != "" {
		if !o.pairsSet {
			o.pairs = []string{recon.PairArchive}
		}
		if !slices.Equal(o.pairs, []string{recon.PairArchive}) {
			return o, errors.New("-snapshot-out and -against apply only to -pairs archive")
		}
	} else if slices.Contains(o.pairs, recon.PairArchive) {
		return o, errors.New("pair archive needs -snapshot-out (before archiving) or -against (after)")
	}
	if len(o.pairs) == 0 {
		return o, errors.New("no pairs selected")
	}
	return o, nil
}

func parseInstant(name, s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("-%s %q: want RFC 3339, e.g. 2026-11-24T03:00:00Z", name, s)
	}
	return t, nil
}

// window 把时间上的窗口换成订单号上的窗口 [since, bound)；0 表示那一头不设限。
// 订单号的高位是创建时间，所以一个时间窗口就是主键上的一段（设计文档 1d 的 7.17）。
//
// 下界：-from（绝对）或 -since（相对现在）。上界：-to（绝对），没给时是现在减 -settle。
// 给 -to 的人自己保证到那一刻为止的数据已经定型：故障实验结束后隔一会儿再比，或者依靠 -recheck。
func (o options) window(now time.Time) (since, bound int64) {
	switch {
	case !o.from.IsZero():
		since = idgen.LowerBound(o.from)
	case o.since > 0:
		since = idgen.LowerBound(now.Add(-o.since))
	}
	switch {
	case !o.to.IsZero():
		bound = idgen.LowerBound(o.to)
	case o.settle > 0:
		bound = idgen.LowerBound(now.Add(-o.settle))
	}
	return since, bound
}

func run(ctx context.Context, logger *slog.Logger, o options, stdout io.Writer) (int, error) {
	// 快照文件先读：-against 时水位线取文件里记的那个。
	var against map[string]*merkle.Tree
	since, bound := o.window(time.Now())
	if o.against != "" {
		f, err := os.Open(o.against)
		if err != nil {
			return exitError, fmt.Errorf("open snapshot: %w", err)
		}
		snap, trees, err := recon.ReadSnapshot(f)
		_ = f.Close()
		if err != nil {
			return exitError, err
		}
		bound, against = snap.Bound, trees
		logger.InfoContext(ctx, "loaded snapshot", "path", o.against, "created_at", snap.CreatedAt, "bound", bound, "trees", len(trees))
	}

	topo, closeAll, err := connect(ctx, o)
	defer closeAll()
	if err != nil {
		return exitError, err
	}
	var pairs []recon.Pair
	for _, name := range o.pairs {
		p, err := recon.Build(name, topo)
		if err != nil {
			return exitError, err
		}
		pairs = append(pairs, p)
	}
	lim := recon.NewLimiter(o.dbConcurrency)

	if o.snapshotOut != "" {
		return exitClean, snapshot(ctx, logger, pairs, bound, lim, o.snapshotOut, stdout)
	}

	var repairer *recon.Repairer
	if o.repair && slices.Contains(o.pairs, recon.PairIndex) {
		if repairer, err = recon.NewRepairer(topo); err != nil {
			return exitError, err
		}
	}
	var couponRepairer *recon.CouponRepairer
	if o.repair && slices.Contains(o.pairs, recon.PairCoupon) {
		addr := strings.TrimSpace(os.Getenv("COUPON_ADDR"))
		if addr == "" {
			return exitError, errors.New("-repair with pair coupon needs COUPON_ADDR (the coupon service's gRPC address)")
		}
		conn, err := grpcx.Dial(addr, grpcx.WithHopTimeout(couponCallTimeout))
		if err != nil {
			return exitError, err
		}
		defer conn.Close() //nolint:errcheck // 进程要退出了
		couponRepairer = recon.NewCouponRepairer(topo, couponClient{couponv1.NewCouponServiceClient(conn)})
	}
	report := &recon.Report{StartedAt: time.Now().UTC()}
	for _, p := range pairs {
		for _, c := range p.Comparisons {
			logger.InfoContext(ctx, "comparing", "comparison", c.Name)
			r, err := recon.Compare(ctx, c, recon.Options{
				Mode: o.mode, Since: since, Bound: bound, MaxRows: o.maxRows, Recheck: o.recheck, MaxExamples: o.maxExamples,
				Limiter: lim, Against: against, Repairer: repairer, CouponRepairer: couponRepairer, Logger: logger,
			})
			if err != nil {
				return exitError, fmt.Errorf("compare %s: %w", c.Name, err)
			}
			report.Results = append(report.Results, r)
		}
	}
	if slices.Contains(o.pairs, recon.PairCoupon) {
		logger.InfoContext(ctx, "checking coupon counts")
		if report.CouponCounts, err = recon.CheckCouponCounts(ctx, topo, recon.CouponCountOptions{}); err != nil {
			return exitError, err
		}
	}
	report.FinishedAt = time.Now().UTC()
	if err := report.WriteText(stdout); err != nil {
		return exitError, fmt.Errorf("write report: %w", err)
	}
	if o.jsonPath != "" {
		if err := writeJSON(o.jsonPath, report); err != nil {
			return exitError, err
		}
	}
	if report.Outstanding() > 0 {
		return exitDiff, nil
	}
	return exitClean, nil
}

func snapshot(ctx context.Context, logger *slog.Logger, pairs []recon.Pair, bound int64, lim *recon.Limiter, path string, stdout io.Writer) error {
	snap := &recon.SnapshotFile{CreatedAt: time.Now().UTC(), Bound: bound}
	for _, p := range pairs {
		for _, c := range p.Comparisons {
			t, rep, err := recon.Snapshot(ctx, c, bound, lim)
			if err != nil {
				return fmt.Errorf("snapshot %s: %w", c.Name, err)
			}
			if err := snap.Add(c.Name, t); err != nil {
				return err
			}
			logger.InfoContext(ctx, "snapshot taken", "comparison", c.Name, "rows", rep.Rows, "statements", rep.Statements)
			fmt.Fprintf(stdout, "%s: rows=%d root=%s leaves=%d statements=%d\n", c.Name, rep.Rows, rep.Root, t.Len(), rep.Statements)
		}
	}
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create snapshot: %w", err)
	}
	if err := snap.Write(f); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close snapshot: %w", err)
	}
	fmt.Fprintf(stdout, "snapshot written to %s (bound %d)\n", path, bound)
	return nil
}

func writeJSON(path string, r *recon.Report) error {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("create json report: %w", err)
	}
	if err := json.MarshalWrite(f, r); err != nil {
		_ = f.Close()
		return fmt.Errorf("write json report: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close json report: %w", err)
	}
	return nil
}

// connect 只连被选中的对账对象用到的库。缺必填的库时留空，由 recon.Build 报错。
func connect(ctx context.Context, o options) (recon.Topology, func(), error) {
	var (
		topo recon.Topology
		dbs  []*recon.DB
	)
	closeAll := func() {
		for _, d := range dbs {
			_ = d.Conn.Close()
		}
	}
	ctx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	// 每个库上同时最多 db-concurrency 条语句，再留两个给修复和复查之外的零星语句。
	maxConns := o.dbConcurrency + 2
	open := func(name, dsn string) (*recon.DB, error) {
		conn, err := mysqlx.Open(ctx, mysqlx.Config{DSN: dsn, MaxOpenConns: maxConns, ReadTimeout: reconReadTimeout})
		if err != nil {
			return nil, fmt.Errorf("connect %s: %w", name, err)
		}
		d := &recon.DB{Name: name, Conn: conn}
		dbs = append(dbs, d)
		return d, nil
	}
	openList := func(env, prefix string) ([]*recon.DB, error) {
		var out []*recon.DB
		for i, dsn := range splitDSNs(os.Getenv(env)) {
			if dsn == "" {
				return nil, fmt.Errorf("%s has an empty DSN", env)
			}
			d, err := open(fmt.Sprintf("%s_%d", prefix, i), dsn)
			if err != nil {
				return nil, err
			}
			out = append(out, d)
		}
		return out, nil
	}
	uses := func(p string) bool { return slices.Contains(o.pairs, p) }

	var err error
	if topo.OrderPrimaries, err = openList("MYSQL_DSNS", "order"); err != nil {
		return topo, closeAll, err
	}
	if len(topo.OrderPrimaries) == 0 {
		return topo, closeAll, errors.New("MYSQL_DSNS is required")
	}
	if topo.OrderReplicas, err = openList("MYSQL_REPLICA_DSNS", "order_replica"); err != nil {
		return topo, closeAll, err
	}
	if dsn := strings.TrimSpace(os.Getenv("ARCHIVE_DSN")); dsn != "" {
		if topo.Archive, err = open("archive", dsn); err != nil {
			return topo, closeAll, err
		}
	}
	if uses(recon.PairIndex) {
		if topo.MerchantIndex, err = openList("MERCHANT_INDEX_DSNS", "merchant_index"); err != nil {
			return topo, closeAll, err
		}
	}
	if dsn := strings.TrimSpace(os.Getenv("PAYMENT_DSN")); dsn != "" && (uses(recon.PairPayment) || uses(recon.PairRefund)) {
		if topo.Payment, err = open("payment", dsn); err != nil {
			return topo, closeAll, err
		}
	}
	if dsn := strings.TrimSpace(os.Getenv("INVENTORY_DSN")); dsn != "" && uses(recon.PairStock) {
		if topo.Inventory, err = open("inventory", dsn); err != nil {
			return topo, closeAll, err
		}
	}
	if dsn := strings.TrimSpace(os.Getenv("LOCATION_DSN")); dsn != "" && uses(recon.PairDispatch) {
		if topo.Location, err = open("location", dsn); err != nil {
			return topo, closeAll, err
		}
	}
	if dsn := strings.TrimSpace(os.Getenv("COUPON_DSN")); dsn != "" && (uses(recon.PairCoupon) || uses(recon.PairRefund)) {
		if topo.Coupon, err = open("coupon", dsn); err != nil {
			return topo, closeAll, err
		}
	}
	// 分片库的个数和布局由 recon.Build 核对：给了 COUPON_DSN 而没给分片库、或者个数不对，都报错，不悄悄少读。
	if uses(recon.PairCoupon) || uses(recon.PairRefund) {
		if topo.CouponShards, err = openList("COUPON_SHARD_DSNS", "coupon"); err != nil {
			return topo, closeAll, err
		}
		// 顺序配反时各 slot 的表名在另一个库里，读到的是另一半 slot 的空表，比出来全是假的差异；这里对着库里记的身份拦下。
		// 个数不合法时不在这里报，留给 recon.Build（它的报错说得出是哪一对需要）。
		if router, rerr := sharding.New(sharding.CouponLayout(len(topo.CouponShards))); rerr == nil {
			conns := make([]*sql.DB, len(topo.CouponShards))
			for i, d := range topo.CouponShards {
				conns[i] = d.Conn
			}
			if err := shardmeta.Check(ctx, conns, router); err != nil {
				return topo, closeAll, fmt.Errorf("COUPON_SHARD_DSNS: %w", err)
			}
		}
	}
	return topo, closeAll, nil
}

// couponClient 把券服务的 gRPC 客户端包成修复用的两个动作。
type couponClient struct{ c couponv1.CouponServiceClient }

func (c couponClient) Redeem(ctx context.Context, orderID int64) error {
	_, err := c.c.Redeem(ctx, &couponv1.RedeemRequest{OrderId: orderID})
	return err
}

func (c couponClient) Release(ctx context.Context, orderID int64) error {
	_, err := c.c.Release(ctx, &couponv1.ReleaseRequest{OrderId: orderID})
	return err
}

// splitDSNs 按逗号拆分，空串返回 nil。
func splitDSNs(v string) []string {
	if strings.TrimSpace(v) == "" {
		return nil
	}
	var out []string
	for d := range strings.SplitSeq(v, ",") {
		out = append(out, strings.TrimSpace(d))
	}
	return out
}
