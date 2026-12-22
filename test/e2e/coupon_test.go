package e2e

// 优惠券的端到端用例（设计文档 8a、ADR-0066）：领券 → 带券下单 → 支付、取消、关单、券不可用这四条路，
// 每条路的终点都核对三方：订单（应付和优惠）、库存、券的状态。
//
// 依赖：E2E_COUPON_BIN（coupon 可执行文件，用它的 template、batch 子命令建模板和批次）、E2E_COUPON_DSN（券的全局库）、E2E_COUPON_SHARD_DSNS（券的分片库，逗号分隔）。
// 两个都由 scripts/e2e.sh 设；没有设时（集群上的 e2e，券服务还没有部署）这些用例跳过。
// E2E_ORDER_DSNS 有的时候另外从订单表读失败原因：对外的订单里只有 failed，没有原因码。

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	couponBinEnv       = "E2E_COUPON_BIN"
	couponDSNEnv       = "E2E_COUPON_DSN"
	couponShardDSNsEnv = "E2E_COUPON_SHARD_DSNS"

	// 用例共用一个批次：满 30 元减 5 元，不限商品，领到之后一天内有效。
	couponThreshold = 3000
	couponFace      = 500
)

type orderItem struct {
	SKUID     string `json:"sku_id"`
	Quantity  int    `json:"quantity"`
	UnitPrice money  `json:"unit_price"`
	Discount  *money `json:"discount"`
}

// couponOrder 是带券的订单里这组用例要看的字段。
type couponOrder struct {
	OrderID      string      `json:"order_id"`
	Status       string      `json:"status"`
	Total        money       `json:"total"`
	UserCouponID string      `json:"user_coupon_id"`
	Discount     *money      `json:"discount"`
	Items        []orderItem `json:"items"`
	FailReason   string      `json:"fail_reason"`
}

type userCoupon struct {
	UserCouponID string `json:"user_coupon_id"`
	BatchID      string `json:"batch_id"`
	Status       string `json:"status"`
	OrderID      string `json:"order_id"`
}

// couponAdminEnv 是运行 coupon 子命令的环境：全局库和分片库的 DSN。
func couponAdminEnv() []string {
	return append(os.Environ(), "MYSQL_DSN="+os.Getenv(couponDSNEnv), "MYSQL_SHARD_DSNS="+os.Getenv(couponShardDSNsEnv))
}

// couponAdmin 运行 coupon 可执行文件的管理子命令（template、batch），返回它打印的 {key: N} 里的 N。
func couponAdmin(key string, args ...string) (string, error) {
	cmd := exec.CommandContext(context.Background(), os.Getenv(couponBinEnv), args...)
	cmd.Env = couponAdminEnv()
	out, err := cmd.Output()
	if err != nil {
		var stderr []byte
		if ee, ok := err.(*exec.ExitError); ok { //nolint:errorlint // exec 返回的就是这个类型
			stderr = ee.Stderr
		}
		return "", fmt.Errorf("coupon %s: %w: %s", args[0], err, stderr)
	}
	var res map[string]int64
	if err := json.Unmarshal(out, &res); err != nil || res[key] == 0 {
		return "", fmt.Errorf("coupon %s printed %q, want {%q: N}", args[0], out, key)
	}
	return strconv.FormatInt(res[key], 10), nil
}

var couponBatch = sync.OnceValues(func() (string, error) {
	tpl, err := couponAdmin("template_id", "template", "-title", "e2e 满 30 减 5", "-kind", "threshold",
		"-threshold", strconv.Itoa(couponThreshold), "-face", strconv.Itoa(couponFace), "-valid-days", "1")
	if err != nil {
		return "", err
	}
	return couponAdmin("batch_id", "batch", "-template", tpl, "-total", "100000", "-per-user", "3")
})

// claimCoupon 给用户领一张券，返回券号。没有配券的可执行文件和库时跳过用例。
func claimCoupon(t *testing.T, userID int64) string {
	t.Helper()
	return claimFrom(t, userID, couponBatch)
}

// claimFrom 给用户从 batchOf 建的批次里领一张券，返回券号。
func claimFrom(t *testing.T, userID int64, batchOf func() (string, error)) string {
	t.Helper()
	if os.Getenv(couponBinEnv) == "" || os.Getenv(couponDSNEnv) == "" {
		t.Skipf("%s and %s are required; run via `make e2e`", couponBinEnv, couponDSNEnv)
	}
	batch, err := batchOf()
	if err != nil {
		t.Fatal(err)
	}
	// 领券在风控不可用时按预案答 503 RISK_UNAVAILABLE（“稍后再试”）。并行的用例里有成批下单的
	// （抢购 300 个并发），CI 的机器上能把风控的决策顶过边车的 0.1 秒，连续 5 次之后 gateway 的边车
	// 把风控摘除 5 秒，这段时间里的领券都是 503（2026-12-22 PR #54 的 e2e 就是这样挂了 9 个用例）。
	// 用到券的用例不是在测风控，照客户端该做的带同一个幂等键重试；被风控挡住的请求没有到过 coupon。
	key := newKey()
	var r response
	eventually(t, 20*time.Second, "the claim to get past the risk check", func() bool {
		r = mustCall(t, http.MethodPost, "/api/v1/coupon-batches/"+batch+"/claim", userID, key, nil)
		if r.status != http.StatusServiceUnavailable || r.errorCode() != "RISK_UNAVAILABLE" {
			return true
		}
		t.Logf("claim coupon: risk is unavailable (ejected by the sidecar after another test's burst?), retrying")
		time.Sleep(200 * time.Millisecond)
		return false
	})
	if r.status != http.StatusOK {
		t.Fatalf("claim coupon: status %d: %s", r.status, r.body)
	}
	var c userCoupon
	r.decode(t, &c)
	if c.UserCouponID == "" || c.Status != "available" || c.BatchID != batch {
		t.Fatalf("claimed coupon = %+v, want an available coupon of batch %s", c, batch)
	}
	return c.UserCouponID
}

// getCoupon 从“我的券”里找出这一张。
func getCoupon(t testing.TB, userID int64, couponID string) userCoupon {
	t.Helper()
	r := mustCall(t, http.MethodGet, "/api/v1/coupons?limit=100", userID, "", nil)
	if r.status != http.StatusOK {
		t.Fatalf("list coupons: status %d: %s", r.status, r.body)
	}
	var list struct {
		Coupons []userCoupon `json:"coupons"`
	}
	r.decode(t, &list)
	for _, c := range list.Coupons {
		if c.UserCouponID == couponID {
			return c
		}
	}
	t.Fatalf("coupon %s is not in user %d's list: %s", couponID, userID, r.body)
	return userCoupon{}
}

// wantCoupon 等券到达指定的状态。核销和释放由订单事件异步驱动，所以要等。
// orderID 非空时还要求券记着这笔订单（locked、redeemed）；为空时要求它不记任何订单（available）。
func wantCoupon(t testing.TB, userID int64, couponID, status, orderID string) {
	t.Helper()
	var got userCoupon
	eventually(t, 10*time.Second, fmt.Sprintf("coupon %s to become %s (order %q)", couponID, status, orderID), func() bool {
		got = getCoupon(t, userID, couponID)
		return got.Status == status && got.OrderID == orderID
	})
}

// submitWithCoupon 提交一笔带券的订单，返回受理的订单号。不在这里 t.Fatal：并发的用例从别的 goroutine 调它。
func submitWithCoupon(t testing.TB, userID, skuID int64, quantity int, couponID string) (string, error) {
	body := createOrderBody(skuID, quantity)
	body["user_coupon_id"] = couponID
	r, err := call(t.Context(), http.MethodPost, "/api/v1/orders", userID, newKey(), body)
	if err != nil {
		return "", err
	}
	if r.status != http.StatusAccepted {
		return "", fmt.Errorf("create order with coupon: status %d: %s", r.status, r.body)
	}
	var o couponOrder
	if err := json.Unmarshal(r.body, &o); err != nil {
		return "", fmt.Errorf("decode accepted order: %w: %s", err, r.body)
	}
	return o.OrderID, nil
}

// waitCouponOrder 等订单离开 creating，返回它带券的那些字段。
func waitCouponOrder(t testing.TB, userID int64, orderID string) couponOrder {
	t.Helper()
	eventually(t, 10*time.Second, "order "+orderID+" to leave creating", func() bool {
		return getOrder(t, userID, orderID).Status != "creating"
	})
	var o couponOrder
	eventually(t, 10*time.Second, "order "+orderID+" to be readable", func() bool {
		r := mustCall(t, http.MethodGet, "/api/v1/orders/"+orderID, userID, "", nil)
		if r.status != http.StatusOK {
			return false
		}
		r.decode(t, &o)
		return true
	})
	return o
}

// mustLandWithCoupon 提交带券的订单并等它落库成待支付，核对金额：应付是商品金额减面额，优惠按行分摊、加起来等于总优惠。
func mustLandWithCoupon(t testing.TB, userID, skuID int64, quantity int, couponID string) couponOrder {
	t.Helper()
	id, err := submitWithCoupon(t, userID, skuID, quantity, couponID)
	if err != nil {
		t.Fatal(err)
	}
	o := waitCouponOrder(t, userID, id)
	goods := int64(quantity) * unitPrice
	if o.Status != "pending_payment" {
		t.Fatalf("order %s became %q, want pending_payment", id, o.Status)
	}
	if o.Total != (money{Amount: goods - couponFace, Currency: "CNY"}) || o.UserCouponID != couponID ||
		o.Discount == nil || *o.Discount != (money{Amount: couponFace, Currency: "CNY"}) {
		t.Fatalf("order %s: total %+v discount %+v coupon %q; want total %d, discount %d, coupon %s",
			id, o.Total, o.Discount, o.UserCouponID, goods-couponFace, couponFace, couponID)
	}
	var shared int64
	for _, it := range o.Items {
		if it.Discount == nil {
			t.Fatalf("order %s: line %s has no discount: %+v", id, it.SKUID, o.Items)
		}
		shared += it.Discount.Amount
	}
	if shared != couponFace {
		t.Fatalf("order %s: line discounts add up to %d, want %d: %+v", id, shared, couponFace, o.Items)
	}
	return o
}

// wantFailedByCoupon 等订单变成 failed，查询接口给出的原因码是 want。
func wantFailedByCoupon(t *testing.T, userID int64, orderID, want string) {
	t.Helper()
	o := waitCouponOrder(t, userID, orderID)
	if o.Status != "failed" || o.Discount != nil {
		t.Fatalf("order %s: status %q discount %+v, want failed without a discount", orderID, o.Status, o.Discount)
	}
	if o.FailReason != want {
		t.Errorf("order %s: fail_reason %q, want %q", orderID, o.FailReason, want)
	}
}

// 用券下单并支付：应付是减完之后的数，支付单按它扣款；订单已支付之后券被核销。
func TestCouponOrderPaid(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()
	coupon := claimCoupon(t, user)

	o := mustLandWithCoupon(t, user, sku, 2, coupon)
	wantStock(t, sku, stock{Available: 8, Reserved: 2, Sold: 0})
	wantCoupon(t, user, coupon, "locked", o.OrderID)

	if r := mustCall(t, http.MethodPost, "/api/v1/orders/"+o.OrderID+"/pay", user, "", nil); r.status != http.StatusAccepted {
		t.Fatalf("pay: status %d: %s", r.status, r.body)
	}
	eventually(t, 10*time.Second, "order to become paid", func() bool {
		return getOrder(t, user, o.OrderID).Status == "paid"
	})
	wantStock(t, sku, stock{Available: 8, Reserved: 0, Sold: 2})
	wantCoupon(t, user, coupon, "redeemed", o.OrderID)

	// 扣的是应付，不是商品金额。
	eventually(t, 10*time.Second, "payment to be acknowledged", func() bool {
		p, found := getPayment(t, user, o.OrderID)
		return found && p.Status == "succeeded" && p.Notified
	})
	if p, _ := getPayment(t, user, o.OrderID); p.Amount != o.Total {
		t.Errorf("payment amount %+v, want the payable %+v", p.Amount, o.Total)
	}
	// 已支付的订单仍然显示优惠。
	if paid := waitCouponOrder(t, user, o.OrderID); paid.Total != o.Total || paid.Discount == nil || paid.Discount.Amount != couponFace {
		t.Errorf("paid order: total %+v discount %+v, want unchanged", paid.Total, paid.Discount)
	}

	// 核销了的券不能再用：下一笔订单失败，库存不受影响，券还是记着第一笔订单。
	id, err := submitWithCoupon(t, user, sku, 2, coupon)
	if err != nil {
		t.Fatal(err)
	}
	wantFailedByCoupon(t, user, id, "COUPON_ALREADY_USED")
	wantStock(t, sku, stock{Available: 8, Reserved: 0, Sold: 2})
	wantCoupon(t, user, coupon, "redeemed", o.OrderID)
}

// 取消带券的订单：库存归还，券退回，而且真的能再用一次。
func TestCouponReturnedOnCancel(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()
	coupon := claimCoupon(t, user)

	first := mustLandWithCoupon(t, user, sku, 2, coupon)
	wantCoupon(t, user, coupon, "locked", first.OrderID)

	// 券被第一笔订单占着的时候，第二笔用同一张券的订单失败，不影响第一笔。
	id, err := submitWithCoupon(t, user, sku, 2, coupon)
	if err != nil {
		t.Fatal(err)
	}
	wantFailedByCoupon(t, user, id, "COUPON_ALREADY_USED")
	wantCoupon(t, user, coupon, "locked", first.OrderID)
	wantStock(t, sku, stock{Available: 8, Reserved: 2, Sold: 0})

	for range 2 { // 重复取消只退一次
		if r := mustCall(t, http.MethodPost, "/api/v1/orders/"+first.OrderID+"/cancel", user, "", nil); r.status != http.StatusOK {
			t.Fatalf("cancel: status %d: %s", r.status, r.body)
		}
	}
	wantStock(t, sku, stock{Available: 10, Reserved: 0, Sold: 0})
	wantCoupon(t, user, coupon, "available", "")

	second := mustLandWithCoupon(t, user, sku, 3, coupon)
	wantCoupon(t, user, coupon, "locked", second.OrderID)
	wantStock(t, sku, stock{Available: 7, Reserved: 3, Sold: 0})
}

// 带券的订单超时没付：关单，库存归还，券退回。
func TestCouponReturnedOnClose(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()
	coupon := claimCoupon(t, user)

	o := mustLandWithCoupon(t, user, sku, 2, coupon)
	wantCoupon(t, user, coupon, "locked", o.OrderID)

	eventually(t, payTimeout+10*time.Second, "order to be closed", func() bool {
		return getOrder(t, user, o.OrderID).Status == "closed"
	})
	wantStock(t, sku, stock{Available: 10, Reserved: 0, Sold: 0})
	wantCoupon(t, user, coupon, "available", "")
}

// 券不能用：订单先被受理（202），落库时变成 failed；已经预占的库存归还，券不受影响。
func TestCouponUnusableFailsOrder(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()
	coupon := claimCoupon(t, user)

	t.Run("below the threshold", func(t *testing.T) {
		// 一件 19.99 元，不到 30 元的门槛。
		id, err := submitWithCoupon(t, user, sku, 1, coupon)
		if err != nil {
			t.Fatal(err)
		}
		wantFailedByCoupon(t, user, id, "COUPON_NOT_APPLICABLE")
	})
	t.Run("someone else's coupon", func(t *testing.T) {
		other := newUser()
		id, err := submitWithCoupon(t, other, sku, 2, coupon)
		if err != nil {
			t.Fatal(err)
		}
		wantFailedByCoupon(t, other, id, "COUPON_NOT_FOUND")
	})
	t.Run("no such coupon", func(t *testing.T) {
		id, err := submitWithCoupon(t, user, sku, 2, "1")
		if err != nil {
			t.Fatal(err)
		}
		wantFailedByCoupon(t, user, id, "COUPON_NOT_FOUND")
	})

	// 三笔失败的订单都不留下库存和券的占用；券还能正常用。
	wantStock(t, sku, stock{Available: 10, Reserved: 0, Sold: 0})
	wantCoupon(t, user, coupon, "available", "")
	o := mustLandWithCoupon(t, user, sku, 2, coupon)
	wantCoupon(t, user, coupon, "locked", o.OrderID)
}

// 同一张券同时用在几笔订单上：正好一笔成功，其余的失败，库存只被成功的那一笔占着。
func TestCouponConcurrentOrdersShareOneCoupon(t *testing.T) {
	t.Parallel()
	const orders = 4 // 不超过 createOrder 按用户的限额（桶容量 5）
	sku, user := newSKU(t, 20), newUser()
	coupon := claimCoupon(t, user)

	ids, errs := make([]string, orders), make([]error, orders)
	var wg sync.WaitGroup
	for i := range orders {
		wg.Go(func() { ids[i], errs[i] = submitWithCoupon(t, user, sku, 2, coupon) })
	}
	wg.Wait()

	var landed []string
	for i, id := range ids {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		switch o := waitCouponOrder(t, user, id); o.Status {
		case "pending_payment":
			landed = append(landed, id)
		case "failed":
			if o.FailReason != "COUPON_ALREADY_USED" {
				t.Errorf("order %s: fail_reason %q, want COUPON_ALREADY_USED", id, o.FailReason)
			}
		default:
			t.Errorf("order %s became %q", id, o.Status)
		}
	}
	if len(landed) != 1 {
		t.Fatalf("%d orders landed with the same coupon (%s), want exactly 1", len(landed), strings.Join(landed, ", "))
	}
	wantCoupon(t, user, coupon, "locked", landed[0])
	wantStock(t, sku, stock{Available: 18, Reserved: 2, Sold: 0})
}
