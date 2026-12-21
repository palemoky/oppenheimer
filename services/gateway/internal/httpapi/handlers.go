package httpapi

import (
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	inventoryv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/inventory/v1"
	locationv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/location/v1"
	orderv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/order/v1"
	orderindexv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/orderindex/v1"
	paymentv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/payment/v1"
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/errx"
	"github.com/palemoky/oppenheimer/pkg/otelx"
	"github.com/palemoky/oppenheimer/services/gateway/internal/httpapi/oas"
)

const (
	userIDHeader         = "X-User-Id"
	idempotencyKeyHeader = "Idempotency-Key"
	maxIdempotencyKeyLen = 64
)

const userIDKey = "user_id"

// identify 按接口的调用方校验身份头：骑手的接口（riderRoutes）要 X-Rider-Id 和 X-Rider-City，其余的要 X-User-Id。
//
// 两组接口挂在同一个中间件链上（生成代码把所有路由注册在一个分组里），所以在这里分流，而不是给骑手的接口另开一个分组：
// 另开分组要么让生成代码注册两遍，要么手写骑手的路由，规范就不再是路由的唯一来源。
// 骑手的接口不看 X-User-Id（带了也不用），用户的接口不看骑手的头。
func (s *server) identify(c *gin.Context) {
	if riderRoutes[routeKey{c.Request.Method, c.FullPath()}] {
		s.requireRider(c)
		return
	}
	s.requireUser(c)
}

// requireUser 从 X-User-Id 取当前用户。1a 没有真实鉴权，这个头就代表已登录用户。
func (s *server) requireUser(c *gin.Context) {
	uid, ok := parseID(c.GetHeader(userIDHeader))
	if !ok {
		writeError(c, http.StatusUnauthorized, "UNAUTHENTICATED", "missing or invalid "+userIDHeader+" header")
		c.Abort()
		return
	}
	c.Set(userIDKey, uid)
	otelx.SetUser(c.Request.Context(), uid)
}

func userID(c *gin.Context) int64 { return c.GetInt64(userIDKey) }

const (
	riderIDHeader   = "X-Rider-Id"
	riderCityHeader = "X-Rider-City"
	riderIDKey      = "rider_id"
	riderCityKey    = "rider_city"
)

// requireRider 从 X-Rider-Id、X-Rider-City 取当前骑手。和 X-User-Id 一样直接信任，不是鉴权（系统里没有登录）。
// 缺少或不合法时答 400 而不是 401：规范里这两个头是骑手端的接入层填的参数，填错了是请求不对，不是“没登录”。
func (s *server) requireRider(c *gin.Context) {
	rid, ok := parseID(c.GetHeader(riderIDHeader))
	if !ok {
		badRequest(c, "missing or invalid "+riderIDHeader+" header")
		c.Abort()
		return
	}
	city, err := strconv.ParseInt(c.GetHeader(riderCityHeader), 10, 32)
	if err != nil || city <= 0 {
		badRequest(c, "missing or invalid "+riderCityHeader+" header")
		c.Abort()
		return
	}
	c.Set(riderIDKey, rid)
	c.Set(riderCityKey, int32(city))
	otelx.SetRider(c.Request.Context(), rid, int32(city))
}

func riderID(c *gin.Context) int64   { return c.GetInt64(riderIDKey) }
func riderCity(c *gin.Context) int32 { return c.GetInt32(riderCityKey) }

// callerID 是调用方的号：骑手的接口是骑手号，其余是用户号。按“用户加接口”限流时用它分桶。
func callerID(c *gin.Context) int64 {
	if id := riderID(c); id != 0 {
		return id
	}
	return userID(c)
}

func badRequest(c *gin.Context, msg string) {
	writeError(c, http.StatusBadRequest, "INVALID_ARGUMENT", msg)
}

// bindError 处理生成代码在绑定参数时报的错（目前只有缺少必填请求头这一种），
// 保证这类错误也用统一的错误结构，而不是生成代码默认的格式。
func bindError(c *gin.Context, err error, status int) {
	writeError(c, status, "INVALID_ARGUMENT", err.Error())
}

// pathID 解析路径参数，失败时已写出 400。
// 生成代码按规范把路径里的 ID 作为字符串传进来，是否为正整数在这里校验。
func pathID(c *gin.Context, name, value string) (int64, bool) {
	n, ok := parseID(value)
	if !ok {
		badRequest(c, "invalid "+name)
	}
	return n, ok
}

// decodeBody 读取并解析 JSON 请求体：限制大小，拒绝未知字段。
// allowEmpty 为 true 时空 body 视为没有传（dst 保持零值）。失败时已写出响应。
func decodeBody(c *gin.Context, dst any, allowEmpty bool) bool {
	body := http.MaxBytesReader(c.Writer, c.Request.Body, maxBodyBytes)
	raw, err := io.ReadAll(body)
	if err != nil {
		if isBodyTooLarge(err) {
			writeError(c, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body too large")
		} else {
			badRequest(c, "failed to read request body")
		}
		return false
	}
	if len(raw) == 0 && allowEmpty {
		return true
	}
	if err := json.Unmarshal(raw, dst, json.RejectUnknownMembers(true)); err != nil {
		badRequest(c, "invalid JSON body")
		return false
	}
	return true
}

// CreateOrder 实现 POST /api/v1/orders。
func (s *server) CreateOrder(c *gin.Context, params oas.CreateOrderParams) {
	// 请求头缺失已被生成代码拦下，这里再校验空值和长度。
	key := params.IdempotencyKey
	if key == "" || len(key) > maxIdempotencyKeyLen {
		badRequest(c, idempotencyKeyHeader+" header is required and must be 1 to "+strconv.Itoa(maxIdempotencyKeyLen)+" characters")
		return
	}
	var req oas.CreateOrderRequest
	if !decodeBody(c, &req, false) {
		return
	}
	if len(req.Items) == 0 {
		badRequest(c, "items must not be empty")
		return
	}
	items := make([]*orderv1.SubmitOrderItem, 0, len(req.Items))
	for _, it := range req.Items {
		if it.SkuId <= 0 || it.Quantity <= 0 {
			badRequest(c, "each item needs a positive sku_id and quantity")
			return
		}
		items = append(items, &orderv1.SubmitOrderItem{SkuId: int64(it.SkuId), Quantity: it.Quantity})
	}

	// 配送信息原样带给 order，范围由它校验（它问 location）。收货坐标是用户的住址，不记在 span 和日志里。
	var delivery *orderv1.Delivery
	if d := req.Delivery; d != nil {
		if d.StoreId <= 0 {
			badRequest(c, "delivery needs a positive store_id")
			return
		}
		otelx.SetStore(c.Request.Context(), int64(d.StoreId))
		delivery = &orderv1.Delivery{StoreId: int64(d.StoreId), Lat: d.Destination.Lat, Lng: d.Destination.Lng}
	}

	// 券号原样带给 order，这里不查券：券在订单落库、价格确定之后才锁定（设计文档 8a 第 5 节）。
	couponIDs, msg := orderCouponIDs(req.UserCouponId, req.UserCouponIds)
	if msg != "" {
		badRequest(c, msg)
		return
	}
	// 一张券不管写在哪个字段里，带给 order 的都是 8a 的那个字段：新旧版本的 order 都认得。
	// 两张券用 user_coupon_ids（设计文档 8b（一）第 7 节）。还没升级的 order 不认识这个字段，会悄悄忽略、
	// 按不用券成交，所以部署的次序是 coupon、order、最后 gateway：gateway 放两张券进来时 order 已经全部是新的。
	var (
		userCouponID  int64
		userCouponIDs []int64
	)
	if len(couponIDs) == 1 {
		userCouponID = couponIDs[0]
	} else {
		userCouponIDs = couponIDs
	}

	// 风控（设计文档 9a 第 8 节）：参数都校验过了、还没有碰下游。受理时没有价格，能给风控的只有件数和券的张数。
	risk := &riskv1.DecideRequest{Scene: riskv1.Scene_SCENE_ORDER_SUBMIT, CouponCount: int32(len(couponIDs))} //nolint:gosec // 最多两张
	for _, it := range items {
		risk.ItemQuantity += int64(it.GetQuantity())
	}
	if delivery != nil {
		risk.AddressKey = addressKey(delivery.GetLat(), delivery.GetLng())
	}
	if !s.riskCheck(c, risk, params.XDeviceId, params.XRiskToken) {
		return
	}

	resp, err := s.deps.Order.SubmitOrder(c.Request.Context(), &orderv1.SubmitOrderRequest{
		UserId:         userID(c),
		IdempotencyKey: key,
		Items:          items,
		Delivery:       delivery,
		UserCouponId:   userCouponID,
		UserCouponIds:  userCouponIDs,
	})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	if resp.GetOrder() == nil {
		s.writeEmptyResponse(c, "SubmitOrder")
		return
	}
	// 订单号在受理之后才有。
	otelx.SetOrder(c.Request.Context(), resp.GetOrder().GetOrderId(), userID(c))
	// 下单是异步的：这里只表示请求已受理，订单还没落库。Location 告诉客户端去哪里轮询结果。
	c.Header("Location", "/api/v1/orders/"+strconv.FormatInt(resp.GetOrder().GetOrderId(), 10))
	writeJSON(c, http.StatusAccepted, toOrder(resp.GetOrder()))
}

// GetOrder 实现 GET /api/v1/orders/{order_id}。
func (s *server) GetOrder(c *gin.Context, rawOrderID oas.OrderId) {
	orderID, ok := pathID(c, "order_id", rawOrderID)
	if !ok {
		return
	}
	otelx.SetOrder(c.Request.Context(), orderID, userID(c))
	resp, err := s.orderDetail(c.Request.Context(), &orderv1.GetOrderRequest{OrderId: orderID, UserId: userID(c)})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	if resp.GetOrder() == nil {
		s.writeEmptyResponse(c, "GetOrder")
		return
	}
	writeJSON(c, http.StatusOK, toOrder(resp.GetOrder()))
}

// CancelOrder 实现 POST /api/v1/orders/{order_id}/cancel。
func (s *server) CancelOrder(c *gin.Context, rawOrderID oas.OrderId) {
	orderID, ok := pathID(c, "order_id", rawOrderID)
	if !ok {
		return
	}
	otelx.SetOrder(c.Request.Context(), orderID, userID(c))
	resp, err := s.deps.Order.CancelOrder(c.Request.Context(), &orderv1.CancelOrderRequest{OrderId: orderID, UserId: userID(c)})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	if resp.GetOrder() == nil {
		s.writeEmptyResponse(c, "CancelOrder")
		return
	}
	writeJSON(c, http.StatusOK, toOrder(resp.GetOrder()))
}

// PayOrder 实现 POST /api/v1/orders/{order_id}/pay。
func (s *server) PayOrder(c *gin.Context, rawOrderID oas.OrderId, params oas.PayOrderParams) {
	orderID, ok := pathID(c, "order_id", rawOrderID)
	if !ok {
		return
	}
	otelx.SetOrder(c.Request.Context(), orderID, userID(c))
	var req oas.PayOrderRequest
	if !decodeBody(c, &req, true) {
		return
	}
	// 没有传 outcome 和传空字符串都表示不指定。
	var requested oas.SimulatedOutcome
	if req.Outcome != nil {
		requested = *req.Outcome
	}
	var outcome paymentv1.SimulatedOutcome
	switch requested {
	case "":
		outcome = paymentv1.SimulatedOutcome_SIMULATED_OUTCOME_UNSPECIFIED
	case oas.SimulatedOutcomeSuccess:
		outcome = paymentv1.SimulatedOutcome_SIMULATED_OUTCOME_SUCCESS
	case oas.SimulatedOutcomeFailure:
		outcome = paymentv1.SimulatedOutcome_SIMULATED_OUTCOME_FAILURE
	default:
		badRequest(c, `outcome must be "success" or "failure"`)
		return
	}

	if !s.riskCheck(c, &riskv1.DecideRequest{Scene: riskv1.Scene_SCENE_PAY, OrderId: orderID}, params.XDeviceId, params.XRiskToken) {
		return
	}

	resp, err := s.deps.Payment.CreatePayment(c.Request.Context(), &paymentv1.CreatePaymentRequest{
		OrderId: orderID,
		UserId:  userID(c),
		Outcome: outcome,
	})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	if resp.GetPayment() == nil {
		s.writeEmptyResponse(c, "CreatePayment")
		return
	}
	// 202：支付单已受理，结果异步产生，客户端需要轮询。
	writeJSON(c, http.StatusAccepted, toPayment(resp.GetPayment()))
}

// GetPayment 实现 GET /api/v1/orders/{order_id}/payment。
func (s *server) GetPayment(c *gin.Context, rawOrderID oas.OrderId) {
	orderID, ok := pathID(c, "order_id", rawOrderID)
	if !ok {
		return
	}
	otelx.SetOrder(c.Request.Context(), orderID, userID(c))
	resp, err := s.deps.Payment.GetPayment(c.Request.Context(), &paymentv1.GetPaymentRequest{OrderId: orderID, UserId: userID(c)})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	if resp.GetPayment() == nil {
		s.writeEmptyResponse(c, "GetPayment")
		return
	}
	writeJSON(c, http.StatusOK, toPayment(resp.GetPayment()))
}

// RequestRefund 实现 POST /api/v1/orders/{order_id}/refunds：对一笔已支付的订单按行、按件数申请退款。
//
// 这里只做请求形状的校验；能不能退、退多少由 order 在订单的行锁里决定（设计文档 8b（二）第 4 节）。
// 202：退款单已受理，钱是异步退的，客户端轮询 GET 同一个路径看结果。同一个幂等键重试拿回同一张退款单。
func (s *server) RequestRefund(c *gin.Context, rawOrderID oas.OrderId, params oas.RequestRefundParams) {
	orderID, ok := pathID(c, "order_id", rawOrderID)
	if !ok {
		return
	}
	otelx.SetOrder(c.Request.Context(), orderID, userID(c))
	key := params.IdempotencyKey
	if key == "" || len(key) > maxIdempotencyKeyLen {
		badRequest(c, idempotencyKeyHeader+" header is required and must be 1 to "+strconv.Itoa(maxIdempotencyKeyLen)+" characters")
		return
	}
	var req oas.RefundRequest
	if !decodeBody(c, &req, false) {
		return
	}
	if len(req.Items) == 0 {
		badRequest(c, "items must not be empty")
		return
	}
	items := make([]*orderv1.RequestRefundItem, 0, len(req.Items))
	for _, it := range req.Items {
		if it.SkuId <= 0 || it.Quantity <= 0 {
			badRequest(c, "each item needs a positive sku_id and quantity")
			return
		}
		if slices.ContainsFunc(items, func(x *orderv1.RequestRefundItem) bool { return x.GetSkuId() == int64(it.SkuId) }) {
			badRequest(c, "sku_id must not repeat")
			return
		}
		items = append(items, &orderv1.RequestRefundItem{SkuId: int64(it.SkuId), Quantity: it.Quantity})
	}
	resp, err := s.deps.Order.RequestRefund(c.Request.Context(), &orderv1.RequestRefundRequest{
		OrderId: orderID, UserId: userID(c), IdempotencyKey: key, Items: items,
	})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	if resp.GetRefund() == nil {
		s.writeEmptyResponse(c, "RequestRefund")
		return
	}
	writeJSON(c, http.StatusAccepted, toRefund(resp.GetRefund()))
}

// ListRefunds 实现 GET /api/v1/orders/{order_id}/refunds。一笔订单的退款单不多（最多每件一张），不分页。
func (s *server) ListRefunds(c *gin.Context, rawOrderID oas.OrderId) {
	orderID, ok := pathID(c, "order_id", rawOrderID)
	if !ok {
		return
	}
	otelx.SetOrder(c.Request.Context(), orderID, userID(c))
	resp, err := s.deps.Order.ListRefunds(c.Request.Context(), &orderv1.ListRefundsRequest{OrderId: orderID, UserId: userID(c)})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	out := oas.RefundList{Refunds: make([]oas.Refund, 0, len(resp.GetRefunds()))}
	for _, r := range resp.GetRefunds() {
		out.Refunds = append(out.Refunds, toRefund(r))
	}
	writeJSON(c, http.StatusOK, out)
}

// GetStock 实现 GET /api/v1/skus/{sku_id}/stock。
func (s *server) GetStock(c *gin.Context, rawSKUID oas.SkuId) {
	skuID, ok := pathID(c, "sku_id", rawSKUID)
	if !ok {
		return
	}
	resp, err := s.stock(c.Request.Context(), &inventoryv1.GetStockRequest{SkuId: skuID})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	writeJSON(c, http.StatusOK, toStock(resp))
}

// defaultNearbyStoresLimit 是查附近的门店不传 limit 时最多返回的门店数。
const defaultNearbyStoresLimit = 20

// location 返回位置服务的客户端；没有配 LOCATION_ADDR 时已写出 503 FEATURE_DISABLED。
// 对客户端来说和开关被关掉一样：这个功能现在没有，过一会儿再来。
func (s *server) location(c *gin.Context) (locationv1.LocationServiceClient, bool) {
	if s.deps.Location == nil {
		writeDegraded(c, errx.ReasonFeatureDisabled, "this feature is not available yet, retry later")
		return nil, false
	}
	return s.deps.Location, true
}

// ListNearbyStores 实现 GET /api/v1/stores/nearby。
//
// 参数在这里只要求能解析成数字（生成代码已经做了），范围由 location 校验，它答 INVALID_ARGUMENT，映射成 400。
// 查询坐标可能就是用户的住址，不记在 span 和日志里。
func (s *server) ListNearbyStores(c *gin.Context, params oas.ListNearbyStoresParams) {
	loc, ok := s.location(c)
	if !ok {
		return
	}
	limit := int32(defaultNearbyStoresLimit)
	if params.Limit != nil {
		limit = *params.Limit
	}
	resp, err := loc.NearbyStores(c.Request.Context(), &locationv1.NearbyStoresRequest{
		Center:  &locationv1.Point{Lat: params.Lat, Lng: params.Lng},
		RadiusM: params.RadiusM,
		Limit:   limit,
	})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	writeJSON(c, http.StatusOK, toNearbyStores(resp))
}

// CheckDelivery 实现 GET /api/v1/stores/{store_id}/deliverable。
// 收货坐标是用户的住址，不记在 span 和日志里；门店号记在 span 上。
func (s *server) CheckDelivery(c *gin.Context, rawStoreID oas.StoreId, params oas.CheckDeliveryParams) {
	storeID, ok := pathID(c, "store_id", rawStoreID)
	if !ok {
		return
	}
	otelx.SetStore(c.Request.Context(), storeID)
	loc, ok := s.location(c)
	if !ok {
		return
	}
	resp, err := loc.CheckDelivery(c.Request.Context(), &locationv1.CheckDeliveryRequest{
		StoreId:     storeID,
		Destination: &locationv1.Point{Lat: params.Lat, Lng: params.Lng},
	})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}
	writeJSON(c, http.StatusOK, toDeliveryCheck(storeID, resp))
}

// writeEmptyResponse 处理下游成功却没带数据的情况，这违反契约，按内部错误处理。
func (s *server) writeEmptyResponse(c *gin.Context, rpc string) {
	s.writeGRPCError(c, errors.New("empty response from "+rpc))
}

const (
	defaultListLimit = 20
	maxListLimit     = 100
)

// listQuery 是两个列表接口共用的查询参数解析结果。
type listQuery struct {
	pageSize int32
	before   int64
	status   orderv1.OrderStatus
}

// parseListQuery 解析列表接口的 limit、cursor、status，失败时已写出 400。
// cursor 对客户端不透明，实际是下一页的 before_order_id（正整数的十进制字符串）。
func parseListQuery(c *gin.Context, limit *int32, cursor *string, status *oas.OrderStatus) (listQuery, bool) {
	q := listQuery{pageSize: defaultListLimit}
	if limit != nil {
		q.pageSize = *limit
		if q.pageSize < 1 || q.pageSize > maxListLimit {
			badRequest(c, "limit must be between 1 and "+strconv.Itoa(maxListLimit))
			return listQuery{}, false
		}
	}

	if cursor != nil && *cursor != "" {
		n, ok := parseID(*cursor)
		if !ok {
			badRequest(c, "invalid cursor")
			return listQuery{}, false
		}
		q.before = n
	}

	// 对外状态名到 proto 枚举；unspecified 和不传一样，表示不筛选。
	if status != nil {
		v, found := orderv1.OrderStatus_value["ORDER_STATUS_"+strings.ToUpper(string(*status))]
		if !found {
			badRequest(c, "invalid status")
			return listQuery{}, false
		}
		q.status = orderv1.OrderStatus(v)
	}
	return q, true
}

// nextCursor 把下一页的 before_order_id 编码成对外的游标；0 表示没有下一页。
func nextCursor(next int64) *string {
	if next <= 0 {
		return nil
	}
	cur := strconv.FormatInt(next, 10)
	return &cur
}

// ListOrders 实现 GET /api/v1/orders。
// 直接读订单库（只查用户所在的分片），一致性强于商家列表；已受理但还没落库的订单不在列表里。
func (s *server) ListOrders(c *gin.Context, params oas.ListOrdersParams) {
	q, ok := parseListQuery(c, params.Limit, params.Cursor, params.Status)
	if !ok {
		return
	}
	resp, err := s.deps.Order.ListUserOrders(c.Request.Context(), &orderv1.ListUserOrdersRequest{
		UserId:        userID(c),
		Status:        q.status,
		PageSize:      q.pageSize,
		BeforeOrderId: q.before,
	})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}

	out := oas.OrderSummaryList{Orders: make([]oas.OrderSummary, 0, len(resp.GetOrders()))}
	for _, o := range resp.GetOrders() {
		out.Orders = append(out.Orders, toOrderSummary(o))
	}
	out.NextCursor = nextCursor(resp.GetNextBeforeOrderId())
	if resp.GetArchiveUnavailable() {
		// 冷库不可用时 order 只返回近期的一段（设计文档 1d 的 6.8）。正常时这个字段不出现。
		out.ArchiveUnavailable = new(true)
	}
	writeJSON(c, http.StatusOK, out)
}

// ListMerchantOrders 实现 GET /api/v1/merchants/{merchant_id}/orders。
// 数据来自异步同步的索引，是最终一致的；cursor 对客户端不透明，实际是下一页的 before_order_id。
func (s *server) ListMerchantOrders(c *gin.Context, rawMerchantID oas.MerchantId, params oas.ListMerchantOrdersParams) {
	merchantID, ok := pathID(c, "merchant_id", rawMerchantID)
	if !ok {
		return
	}
	q, ok := parseListQuery(c, params.Limit, params.Cursor, params.Status)
	if !ok {
		return
	}

	resp, err := s.deps.OrderIndex.ListMerchantOrders(c.Request.Context(), &orderindexv1.ListMerchantOrdersRequest{
		MerchantId:    merchantID,
		Status:        q.status,
		PageSize:      q.pageSize,
		BeforeOrderId: q.before,
	})
	if err != nil {
		s.writeGRPCError(c, err)
		return
	}

	out := oas.MerchantOrderList{Orders: make([]oas.MerchantOrder, 0, len(resp.GetOrders()))}
	for _, o := range resp.GetOrders() {
		out.Orders = append(out.Orders, toMerchantOrder(o))
	}
	out.NextCursor = nextCursor(resp.GetNextBeforeOrderId())
	writeJSON(c, http.StatusOK, out)
}
