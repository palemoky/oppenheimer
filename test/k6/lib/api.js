// 8 个接口各一个函数，外加下单和轮询两个组合动作。
// 每个请求打 tag name=<operationId>，不让带 ID 的 URL 成为指标标签。
import http from 'k6/http';
import exec from 'k6/execution';
import { sleep } from 'k6';
import { cfg } from './config.js';
import * as m from './metrics.js';

// 预期的状态码：2xx、409（库存不足、限购、状态不允许）、429（限流、背压、读名额满）。
// 其余（5xx、超时、连接错误 status=0，以及 400/401/404）算失败，进 http_req_failed。
http.setResponseCallback(http.expectedStatuses({ min: 200, max: 299 }, 409, 429));

// 按编号算一个固定的假客户端地址，让 gateway（TRUSTED_PROXIES 信任压测机）把每个骑手、每个用户当成不同的客户端，
// 不被“每个地址每秒 200 次”的限流挡掉。骑手用 11.0.0.0/8，用户用 12.0.0.0/8：不在回环、链路本地、
// 常见的私网和容器网段里，也不会真的被连接（只是写在头里的字符串）。编号取低 24 位。
export function fakeAddr(prefix, n) {
  const x = n % 16777216;
  return `${prefix}.${(x >> 16) & 255}.${(x >> 8) & 255}.${x & 255}`;
}

// 攻击脚本（attack-*.js）用的预期状态码：2xx、409、429，加上被风控拦下的 403，
// 以及风控不可用（503 且原因码是 RISK_UNAVAILABLE）。其余的 503 和 5xx 仍然算失败。
function riskExpected(res) {
  const s = res.status;
  if ((s >= 200 && s < 300) || s === 403 || s === 409 || s === 429) return true;
  return s === 503 && typeof res.body === 'string' && res.body.indexOf('RISK_UNAVAILABLE') >= 0;
}

function headers(user, extra) {
  const h = { 'X-User-Id': String(user), 'X-Load-Run': cfg.runId };
  if (cfg.spoofAddr) h['X-Forwarded-For'] = fakeAddr(12, Number(user) - cfg.userBase);
  if (cfg.hostHeader) h.Host = cfg.hostHeader;
  if (extra) Object.assign(h, extra);
  return h;
}

// 登记失败/非 2xx 的原因码。body 只在 status >= 400 时才解析。
function noteReason(res, op, group) {
  if (res.status >= 200 && res.status < 300) return;
  let reason;
  if (res.status === 0) {
    reason = res.error_code === 1050 ? 'TIMEOUT' : 'CONN_ERROR';
  } else {
    let code = '';
    if (res.body) {
      try {
        code = JSON.parse(res.body).error.code || '';
      } catch (e) {
        code = '';
      }
    }
    reason = m.normReason(code);
    if (reason === 'OTHER' && res.status >= 500) reason = 'HTTP_5XX';
  }
  const tags = { reason, op };
  if (group) tags.load_group = group;
  m.reasonCnt.add(1, tags);
}

// opts: {body, discard, key, group, extraTags}
function call(op, method, path, user, opts = {}) {
  const tags = { name: op };
  if (opts.group) tags.load_group = opts.group;
  if (opts.extraTags) Object.assign(tags, opts.extraTags);
  const params = {
    headers: headers(user, opts.key ? { 'Idempotency-Key': opts.key, 'Content-Type': 'application/json' } : null),
    tags,
    timeout: cfg.reqTimeout,
    responseType: opts.discard ? 'none' : 'text',
  };
  // 攻击脚本：设备号头，以及把风控的 403、RISK_UNAVAILABLE 的 503 当作预期结果。
  if (opts.json) params.headers['Content-Type'] = 'application/json';
  if (opts.device) params.headers['X-Device-Id'] = opts.device;
  if (opts.risk) params.responseCallback = riskExpected;
  // 骑手的请求：不带 X-User-Id，带 X-Rider-Id、X-Rider-City 和骑手自己的假地址。
  if (opts.rider) {
    const h = { 'X-Rider-Id': String(opts.rider.id), 'X-Rider-City': String(opts.rider.city), 'X-Load-Run': cfg.runId };
    if (cfg.spoofAddr) h['X-Forwarded-For'] = fakeAddr(11, opts.rider.id);
    if (cfg.hostHeader) h.Host = cfg.hostHeader;
    if (opts.body !== undefined) h['Content-Type'] = 'application/json';
    params.headers = h;
  }
  // 这个接口上的 404 是正常结果（付款后派单还没建好）。
  if (opts.expect404) params.responseCallback = http.expectedStatuses({ min: 200, max: 299 }, 404, 409, 429);
  const res = http.request(method, `${cfg.baseUrl}${path}`, opts.body === undefined ? null : opts.body, params);
  noteReason(res, op, opts.group);
  return res;
}

function parse(res) {
  if (res.status < 200 || res.status >= 300 || !res.body) return null;
  try {
    return JSON.parse(res.body);
  } catch (e) {
    return null;
  }
}

export function listOrders(user, group) {
  return call('listOrders', 'GET', '/api/v1/orders?limit=20', user, { discard: true, group });
}

// 返回 {res, order}；202 时 order 是响应里的订单（k6 的响应对象不能加属性，所以另包一层）。
// couponId（可选）：这笔订单要用的券，写进 user_coupon_id（int64 的十进制字符串）。
// extra（可选）：{device, risk}，攻击脚本用，见 call。
export function createOrder(user, skuId, quantity, key, group, delivery, couponId, extra) {
  const req = { items: [{ sku_id: String(skuId), quantity }] };
  if (delivery) req.delivery = delivery; // {store_id, destination:{lat,lng}}
  if (couponId) req.user_coupon_id = String(couponId);
  const body = JSON.stringify(req);
  const res = call('createOrder', 'POST', '/api/v1/orders', user, { body, key, group, device: extra && extra.device, risk: extra && extra.risk });
  const tags = group ? { load_group: group } : {};
  m.createCnt.add(1, tags);
  let order = null;
  if (res.status === 202) {
    order = parse(res);
    m.acceptMs.add(res.timings.duration, tags);
  }
  return { res, order };
}

export function getOrder(user, orderId, group) {
  const res = call('getOrder', 'GET', `/api/v1/orders/${orderId}`, user, { group });
  return { res, order: parse(res) };
}

export function cancelOrder(user, orderId, group) {
  return call('cancelOrder', 'POST', `/api/v1/orders/${orderId}/cancel`, user, { discard: true, group });
}

export function payOrder(user, orderId, group) {
  return call('payOrder', 'POST', `/api/v1/orders/${orderId}/pay`, user, { discard: true, group });
}

// 发起支付并指定模拟的结果（outcome: 'success' | 'failure'，gateway.yaml 的 PayOrderRequest）。
// 响应体不丢：被风控拦下时要读原因码。extra（可选）：{device, risk}。
export function payOrderWith(user, orderId, outcome, group, extra) {
  return call('payOrder', 'POST', `/api/v1/orders/${orderId}/pay`, user, {
    body: JSON.stringify({ outcome }),
    json: true, // 接口规范里支付不带幂等键，只要 Content-Type
    group,
    device: extra && extra.device,
    risk: extra && extra.risk,
  });
}

export function getPayment(user, orderId, group) {
  return call('getPayment', 'GET', `/api/v1/orders/${orderId}/payment`, user, { discard: true, group });
}

export function getStock(user, skuId, group) {
  return call('getStock', 'GET', `/api/v1/skus/${skuId}/stock`, user, { discard: true, group });
}

export function listMerchantOrders(user, merchantId, group) {
  return call('listMerchantOrders', 'GET', `/api/v1/merchants/${merchantId}/orders?limit=20`, user, {
    discard: true,
    group,
  });
}

// 用户查订单的配送进展。付款后派单是异步建的，刚付款时 404（DISPATCH_NOT_FOUND）是正常的。
export function getDelivery(user, orderId) {
  const res = call('getDelivery', 'GET', `/api/v1/orders/${orderId}/delivery`, user, { expect404: true });
  return { res, delivery: parse(res) };
}

// ---- 骑手的接口（请求头是 X-Rider-Id、X-Rider-City）。rd: {id, city} ----

export function reportLocation(rd, lat, lng, reportedAtMs) {
  const body = JSON.stringify({ position: { lat, lng }, reported_at_ms: reportedAtMs });
  const res = call('reportRiderLocation', 'POST', '/api/v1/rider/location', 0, { rider: rd, body });
  return { res, ack: parse(res) };
}

export function getRiderDispatch(rd) {
  const res = call('getRiderDispatch', 'GET', '/api/v1/rider/dispatch', 0, { rider: rd });
  const r = parse(res);
  return { res, dispatch: r ? r.dispatch : null };
}

export function acceptDispatch(rd, orderId, attempt) {
  const body = JSON.stringify({ attempt });
  return call('acceptDispatch', 'POST', `/api/v1/rider/dispatches/${orderId}/accept`, 0, { rider: rd, body, discard: true });
}

export function rejectDispatch(rd, orderId, attempt) {
  const body = JSON.stringify({ attempt });
  return call('rejectDispatch', 'POST', `/api/v1/rider/dispatches/${orderId}/reject`, 0, { rider: rd, body, discard: true });
}

export function completeDispatch(rd, orderId) {
  return call('completeDispatch', 'POST', `/api/v1/rider/dispatches/${orderId}/complete`, 0, { rider: rd, discard: true });
}

// ---- 门店的读接口（X-User-Id；位置服务，不需要骑手身份） ----

// 附近的门店。tags 是额外的请求标签（nearby.js 用 radius 标半径档，取值是有限的枚举）。
// 返回 {res, count}：count 是返回的门店数，响应不可用时为 -1。
export function listNearbyStores(user, lat, lng, radiusM, limit, tags) {
  const path = `/api/v1/stores/nearby?lat=${lat.toFixed(6)}&lng=${lng.toFixed(6)}&radius_m=${radiusM}&limit=${limit}`;
  const res = call('listNearbyStores', 'GET', path, user, { extraTags: tags });
  const r = parse(res);
  return { res, count: r && Array.isArray(r.stores) ? r.stores.length : -1 };
}

// 收货地址在不在门店的配送范围里。返回 {res, deliverable}，响应不可用时 deliverable 为 null。
export function checkDelivery(user, storeId, lat, lng) {
  const path = `/api/v1/stores/${storeId}/deliverable?lat=${lat.toFixed(6)}&lng=${lng.toFixed(6)}`;
  const res = call('checkDelivery', 'GET', path, user, {});
  const r = parse(res);
  return { res, deliverable: r && typeof r.deliverable === 'boolean' ? r.deliverable : null };
}

// ---- 券 ----

// 领一张券。key 是幂等键：超时或 5xx 之后带同一个键重试不会多领（gateway.yaml 的 claimCoupon）。
// 响应体不丢：409 的原因码（领完了、到上限了）是这个场景要数的东西。
// extra（可选）：{device, risk}，攻击脚本用，见 call。
export function claimCoupon(user, batchId, key, extra) {
  return call('claimCoupon', 'POST', `/api/v1/coupon-batches/${batchId}/claim`, user, {
    key,
    device: extra && extra.device,
    risk: extra && extra.risk,
  });
}

// ---- 组合动作 ----

// 幂等键：lt-<RUN_ID>-<虚拟用户号>-<该虚拟用户内的序号>。虚拟用户号让它在全局唯一。
let seq = 0;
export function nextKey() {
  seq++;
  return `lt-${cfg.runId}-${exec.vu.idInTest}-${seq}`;
}

// 下单。被受理（202）时输出一行订单号清单（console.log，由包装脚本提取成 orders.jsonl）。
// 返回 {res, orderId, key, acceptedAtMs}；orderId 为 null 表示没被受理。
export function placeOrder(user, skuId, quantity, group, delivery, couponId, extra) {
  const key = nextKey();
  const { res, order } = createOrder(user, skuId, quantity, key, group, delivery, couponId, extra);
  if (res.status !== 202 || !order || !order.order_id) {
    return { res, orderId: null, key, acceptedAtMs: 0 };
  }
  const now = Date.now();
  const orderId = String(order.order_id); // ID 一律当字符串
  const tags = group ? { load_group: group } : {};
  m.accepted.add(1, tags);
  console.log(
    JSON.stringify({
      run: cfg.runId,
      user_id: String(user),
      order_id: orderId,
      idempotency_key: key,
      sku_id: String(skuId),
      quantity,
      accepted_at: new Date(now).toISOString(),
    }),
  );
  return { res, orderId, key, acceptedAtMs: now };
}

// 轮询到订单离开 creating。返回最终状态字符串，超时返回 'timeout'。
//
// 间隔按接口规范里写给客户端的规则退避（gateway.yaml 的“下单”）：从 POLL_INTERVAL_MS 起，每次乘 POLL_BACKOFF，
// 最长 POLL_MAX_INTERVAL_MS；收到 429 时至少等 Retry-After。固定 100 毫秒不退避的轮询在落库变慢时
// 会把查询量放大好几倍（3b 第 0 轮），那量到的是压测脚本自己制造的过载。POLL_BACKOFF=1 是原来的固定间隔。
export function pollLanded(user, orderId, acceptedAtMs, group) {
  const deadline = acceptedAtMs + cfg.pollTimeoutMs;
  const tags = group ? { load_group: group } : {};
  let interval = cfg.pollIntervalMs;
  let wait = interval;
  for (;;) {
    // 不睡过超时的时刻：最后一次查询落在超时点上，超时的判定不因为退避而推迟。
    sleep(Math.max(Math.min(wait, deadline - Date.now()), 0) / 1000);
    const { res, order } = getOrder(user, orderId, group);
    if (res.status === 200 && order && order.status !== 'creating') {
      const st = order.status;
      m.landingMs.add(Date.now() - acceptedAtMs, tags);
      if (st === 'failed') m.orderFailed.add(1, tags);
      else m.landed.add(1, tags);
      return st;
    }
    // 429（READ_BUSY、限流）、404、5xx：继续轮询到超时，请求本身的结果已记入原因码和失败率。
    if (Date.now() >= deadline) {
      m.pollTimeout.add(1, tags);
      return 'timeout';
    }
    interval = Math.min(interval * cfg.pollBackoff, cfg.pollMaxIntervalMs);
    wait = interval;
    if (res.status === 429) {
      const ra = Number(res.headers['Retry-After']);
      if (ra > 0) wait = Math.max(wait, ra * 1000);
    }
  }
}

// ---- 攻击脚本：把一次响应归成有限的结果并计数 ----

// 返回 pass、rejected（RISK_REJECTED）、verify（RISK_VERIFY_REQUIRED）、unavailable（RISK_UNAVAILABLE）、
// rate_limited（429）、other_error。响应体要保留（不能 discard）才认得出原因码。
export function attackOutcome(res) {
  if (res.status >= 200 && res.status < 300) return 'pass';
  if (res.status === 429) return 'rate_limited';
  if (res.status === 403 || res.status === 503) {
    let code = '';
    try {
      code = JSON.parse(res.body).error.code || '';
    } catch (e) {
      code = '';
    }
    if (code === 'RISK_REJECTED') return 'rejected';
    if (code === 'RISK_VERIFY_REQUIRED') return 'verify';
    if (code === 'RISK_UNAVAILABLE') return 'unavailable';
  }
  return 'other_error';
}

// op 是 operationId。返回结果类别。
export function recordAttack(op, res) {
  const outcome = attackOutcome(res);
  m.attackCnt.add(1, { op, outcome });
  return outcome;
}
