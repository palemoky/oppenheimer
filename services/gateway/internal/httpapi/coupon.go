// 本文件是优惠券的三个接口：领券、我的券（设计文档 8a）、试算（设计文档 8b（一））。
// 下单用券在 CreateOrder 里，只是把券号带给 order。

package httpapi

import (
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
	inventoryv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/inventory/v1"
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi/oas"
)

// coupon 返回券服务的客户端；没有配 COUPON_ADDR 时已写出 503 FEATURE_DISABLED（和 location 同一个做法）。
func (s *server) coupon(c *gin.Context) (couponv1.CouponServiceClient, bool) {
	if s.deps.Coupon == nil {
		writeDegraded(c, errx.ReasonFeatureDisabled, "this feature is not available yet, retry later")
		return nil, false
	}
	return s.deps.Coupon, true
}

// ClaimCoupon 实现 POST /api/v1/coupon-batches/{batch_id}/claim。
//
// 超发和每人限领由券服务保证，这里只转发。幂等键原样带下去：超时之后客户端用同一个键重试，拿到的是同一张券。
func (s *server) ClaimCoupon(c *gin.Context, rawBatchID oas.BatchId, params oas.ClaimCouponParams) {
	client, ok := s.coupon(c)
	if !ok {
		return
	}
	batchID, ok := pathID(c, "batch_id", rawBatchID)
	if !ok {
		return
	}
	key := params.IdempotencyKey
	if key == "" || len(key) > maxIdempotencyKeyLen {
		badRequest(c, idempotencyKeyHeader+" header is required and must be 1 to "+strconv.Itoa(maxIdempotencyKeyLen)+" characters")
		return
	}
	// 风控在领券之前（设计文档 9a 第 8 节）。风控答不出来时这里默认是拒绝：券是送出去的钱。
	if !s.riskCheck(c, &riskv1.DecideRequest{Scene: riskv1.Scene_SCENE_COUPON_CLAIM, BatchId: batchID}, params.XDeviceId, params.XRiskToken) {
		return
	}
	resp, err := client.Claim(c.Request.Context(), &couponv1.ClaimRequest{
		UserId:         userID(c),
		BatchId:        batchID,
		IdempotencyKey: key,
	})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	if resp.GetCoupon() == nil {
		s.writeEmptyResponse(c, "Claim")
		return
	}
	writeJSON(c, http.StatusOK, toUserCoupon(resp.GetCoupon()))
}

// orderCouponIDs 从下单请求的两个字段里取出要用的券号。两个字段只能给一个；user_coupon_ids 里 1 到 2 个，
// 都是正数，不重复。msg 非空表示请求不对。能不能同用、券本身能不能用这里不管，那是落库时券服务的事。
func orderCouponIDs(one *oas.ID, many *[]oas.ID) (ids []int64, msg string) {
	switch {
	case one != nil && many != nil:
		return nil, "give either user_coupon_id or user_coupon_ids, not both"
	case one != nil:
		if *one <= 0 {
			return nil, "user_coupon_id must be positive"
		}
		return []int64{int64(*one)}, ""
	case many == nil:
		return nil, ""
	}
	if n := len(*many); n < 1 || n > 2 {
		return nil, "user_coupon_ids must have 1 or 2 coupons"
	}
	for _, id := range *many {
		if id <= 0 {
			return nil, "user_coupon_ids must be positive"
		}
		if slices.Contains(ids, int64(id)) {
			return nil, "user_coupon_ids must not repeat a coupon"
		}
		ids = append(ids, int64(id))
	}
	return ids, ""
}

// maxQuoteItems 是一次试算最多的商品行数，和 inventory.GetPrices 一次最多查的 SKU 数一样。
const maxQuoteItems = 100

// QuoteCoupons 实现 POST /api/v1/coupons/quote（设计文档 8b（一）第 6 节）。
//
// 两步：向库存服务要这些商品的单价和商家，算出各行的金额；交给券服务试算。这里不算优惠，也不判断券能不能用，
// 那是券服务的事，而且和下单之后落库时的 Lock 是同一套代码。价格由 gateway 去取而不是让客户端报：
// 客户端报的价格不可信，试算出来的数会和下单之后的对不上。
//
// 只读：不锁券，不占库存，可以随意重试。
func (s *server) QuoteCoupons(c *gin.Context) {
	client, ok := s.coupon(c)
	if !ok {
		return
	}
	var req oas.CouponQuoteRequest
	if !decodeBody(c, &req, false) {
		return
	}
	if n := len(req.Items); n == 0 || n > maxQuoteItems {
		badRequest(c, "items must have 1 to "+strconv.Itoa(maxQuoteItems)+" entries")
		return
	}
	skuIDs := make([]int64, 0, len(req.Items))
	for _, it := range req.Items {
		if it.SkuId <= 0 || it.Quantity <= 0 {
			badRequest(c, "each item needs a positive sku_id and quantity")
			return
		}
		if slices.Contains(skuIDs, int64(it.SkuId)) {
			badRequest(c, "items must not repeat a sku_id")
			return
		}
		skuIDs = append(skuIDs, int64(it.SkuId))
	}
	selected, msg := orderCouponIDs(nil, req.UserCouponIds)
	if msg != "" {
		badRequest(c, msg)
		return
	}

	ctx := c.Request.Context()
	prices, err := s.deps.Inventory.GetPrices(ctx, &inventoryv1.GetPricesRequest{SkuIds: skuIDs})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	if len(prices.GetPrices()) != len(skuIDs) {
		s.writeGRPCError(c, fmt.Errorf("inventory returned %d prices for %d skus", len(prices.GetPrices()), len(skuIDs)))
		return
	}
	first := prices.GetPrices()[0]
	quote := &couponv1.QuoteRequest{
		UserId: userID(c), MerchantId: first.GetMerchantId(), Currency: first.GetUnitPrice().GetCurrency(),
		Lines: make([]*couponv1.LockLine, len(skuIDs)), UserCouponIds: selected,
	}
	var goods int64
	for i, p := range prices.GetPrices() {
		if p.GetSkuId() != skuIDs[i] {
			s.writeGRPCError(c, fmt.Errorf("inventory returned the price of sku %d for sku %d", p.GetSkuId(), skuIDs[i]))
			return
		}
		// 一笔订单的商品属于同一个商家、同一个币种；下单时由库存服务检查（MIXED_MERCHANTS），这里先说出来。
		if p.GetMerchantId() != quote.GetMerchantId() || p.GetUnitPrice().GetCurrency() != quote.GetCurrency() {
			badRequest(c, "items must belong to one merchant and be priced in one currency")
			return
		}
		price, qty := p.GetUnitPrice().GetAmount(), int64(req.Items[i].Quantity)
		if price < 0 || (price > 0 && qty > (math.MaxInt64-goods)/price) {
			badRequest(c, "order amount is out of range")
			return
		}
		quote.Lines[i] = &couponv1.LockLine{SkuId: skuIDs[i], Amount: price * qty}
		goods += price * qty
	}

	resp, err := client.Quote(ctx, quote)
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	cur := quote.GetCurrency()
	out := oas.CouponQuote{
		GoodsAmount: oas.Money{Amount: goods, Currency: cur},
		Coupons:     make([]oas.QuotedCoupon, 0, len(resp.GetCoupons())),
		Best:        toStackQuote(resp.GetBest(), goods, cur),
		Selected:    toStackQuote(resp.GetSelected(), goods, cur),
		Stale:       prices.GetStale(),
		Truncated:   resp.GetTruncated(),
	}
	for _, qc := range resp.GetCoupons() {
		o := oas.QuotedCoupon{Coupon: toUserCoupon(qc.GetCoupon()), Usable: qc.GetUsable()}
		if qc.GetUsable() {
			o.Discount = &oas.Money{Amount: qc.GetDiscount(), Currency: cur}
		} else if r := qc.GetReason(); r != "" {
			o.Reason = &r
		}
		out.Coupons = append(out.Coupons, o)
	}
	if qe := resp.GetSelectedError(); qe != nil {
		out.SelectedError = zeroOf(out.SelectedError)
		out.SelectedError.Reason = qe.GetReason()
		if id := qe.GetUserCouponId(); id != 0 {
			v := oas.ID(id)
			out.SelectedError.UserCouponId = &v
		}
	}
	writeJSON(c, http.StatusOK, out)
}

// zeroOf 返回一个新的 T。生成的代码里有没有名字的结构体类型（selected_error），用它建出来而不用照抄一遍字段。
func zeroOf[T any](*T) *T { return new(T) }

// toStackQuote 把券服务算的一组券变成对外的样子；没有这一组时是 nil。
func toStackQuote(st *couponv1.QuotedStack, goods int64, currency string) *oas.CouponStackQuote {
	if st == nil {
		return nil
	}
	discount := st.GetDiscount().GetAmount()
	out := &oas.CouponStackQuote{
		Coupons:  make([]oas.CouponDiscount, 0, len(st.GetCoupons())),
		Discount: oas.Money{Amount: discount, Currency: currency},
		Payable:  oas.Money{Amount: goods - discount, Currency: currency},
	}
	for _, c := range st.GetCoupons() {
		out.Coupons = append(out.Coupons, oas.CouponDiscount{
			UserCouponId: oas.ID(c.GetUserCouponId()), Discount: oas.Money{Amount: c.GetDiscount(), Currency: currency},
		})
	}
	return out
}

// ListCoupons 实现 GET /api/v1/coupons。cursor 对客户端不透明，实际是下一页的 before_user_coupon_id。
func (s *server) ListCoupons(c *gin.Context, params oas.ListCouponsParams) {
	client, ok := s.coupon(c)
	if !ok {
		return
	}
	// limit 和 cursor 的规则与订单列表一样；状态是券自己的枚举，单独解析。
	q, ok := parseListQuery(c, params.Limit, params.Cursor, nil)
	if !ok {
		return
	}
	var status couponv1.UserCouponStatus
	if params.Status != nil {
		v, found := couponv1.UserCouponStatus_value["USER_COUPON_STATUS_"+strings.ToUpper(string(*params.Status))]
		if !found {
			badRequest(c, "invalid status")
			return
		}
		status = couponv1.UserCouponStatus(v)
	}
	resp, err := client.ListUserCoupons(c.Request.Context(), &couponv1.ListUserCouponsRequest{
		UserId:             userID(c),
		Status:             status,
		PageSize:           q.pageSize,
		BeforeUserCouponId: q.before,
	})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	out := oas.UserCouponList{Coupons: make([]oas.UserCoupon, 0, len(resp.GetCoupons()))}
	for _, uc := range resp.GetCoupons() {
		out.Coupons = append(out.Coupons, toUserCoupon(uc))
	}
	out.NextCursor = nextCursor(resp.GetNextBeforeUserCouponId())
	writeJSON(c, http.StatusOK, out)
}

func toUserCoupon(uc *couponv1.UserCoupon) oas.UserCoupon {
	rule := uc.GetRule()
	d := oas.UserCoupon{
		UserCouponId: oas.ID(uc.GetUserCouponId()),
		BatchId:      oas.ID(uc.GetBatchId()),
		Title:        uc.GetTitle(),
		Status:       oas.UserCouponStatus(enumName(uc.GetStatus().String(), "USER_COUPON_STATUS_")),
		Kind:         oas.CouponKind(enumName(rule.GetKind().String(), "COUPON_KIND_")),
		Scope:        oas.CouponScope(enumName(rule.GetScope().String(), "COUPON_SCOPE_")),
		Layer:        oas.CouponLayer(enumName(rule.GetLayer().String(), "COUPON_LAYER_")),
		Exclusive:    rule.GetExclusive(),
		ValidFrom:    utc(uc.GetValidFrom()),
		ValidUntil:   utc(uc.GetValidUntil()),
		ClaimTime:    utc(uc.GetClaimTime()),
		OrderId:      optID(uc.GetOrderId()),
		MerchantId:   optID(rule.GetMerchantId()),
		FaceValue:    optMoney(rule.GetFaceValue()),
	}
	// 门槛和封顶为 0 表示没有，对外不出现。
	if rule.GetThreshold().GetAmount() > 0 {
		d.Threshold = optMoney(rule.GetThreshold())
	}
	if rule.GetMaxDiscount().GetAmount() > 0 {
		d.MaxDiscount = optMoney(rule.GetMaxDiscount())
	}
	if bps := rule.GetPayRateBps(); bps > 0 {
		d.PayRateBps = &bps
	}
	if ids := rule.GetSkuIds(); len(ids) > 0 {
		skus := make([]oas.ID, 0, len(ids))
		for _, id := range ids {
			skus = append(skus, oas.ID(id))
		}
		d.SkuIds = &skus
	}
	return d
}
