// 本文件是优惠券的两个接口：领券、我的券（设计文档 8a）。下单用券在 CreateOrder 里，只是把券号带给 order。

package httpapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	couponv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/coupon/v1"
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
