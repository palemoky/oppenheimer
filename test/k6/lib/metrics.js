// 自定义指标、公共阈值、汇总输出。
import { Counter, Rate, Trend } from 'k6/metrics';
import { cfg } from './config.js';

// 受理耗时：下单请求本身（只记被受理的 202）。
export const acceptMs = new Trend('lt_accept_ms', true);
// 落库耗时：从下单返回到轮询看到订单离开 creating。
export const landingMs = new Trend('lt_landing_ms', true);
// 下单请求总数（不论结果），用来算比例。
export const createCnt = new Counter('lt_create');
// 各种非 2xx 或失败的原因码计数，tag reason 取值有限（见 REASONS）。
export const reasonCnt = new Counter('lt_reason');
// 业务结果。
export const accepted = new Counter('lt_accepted');
export const landed = new Counter('lt_landed'); // 落库成功：离开 creating 进入 pending_payment
export const orderFailed = new Counter('lt_order_failed'); // 落库失败：状态 failed
export const paid = new Counter('lt_paid'); // 支付被受理（202）
export const cancelled = new Counter('lt_cancelled'); // 取消成功（200）
export const pollTimeout = new Counter('lt_poll_timeout'); // 轮询超时仍是 creating

// 骑手场景。
export const riderReports = new Counter('lt_rider_reports'); // 上报位置的请求数（不论结果）
export const riderReportAccepted = new Rate('lt_rider_report_accepted'); // 200 里 accepted=true 的比例
export const dispatchGets = new Counter('lt_dispatch_gets'); // 骑手取单
export const dispatchAccepts = new Counter('lt_dispatch_accepts'); // 接单成功（204）
export const dispatchRejects = new Counter('lt_dispatch_rejects'); // 拒单成功（204）
export const dispatchIgnored = new Counter('lt_dispatch_ignored'); // 看到了 offered 的单但不理（等超时改派）
export const dispatchCompletes = new Counter('lt_dispatch_completes'); // 送达成功（204）
export const dispatchNotOffered = new Counter('lt_dispatch_not_offered'); // 409 DISPATCH_NOT_OFFERED：接晚了，正常，不算失败
export const deliveryOrders = new Counter('lt_delivery_orders'); // 付款被受理的带配送订单
export const trackAccepted = new Counter('lt_track_accepted'); // 抽样跟踪的订单：看到有人接单（或已送达）
export const trackFailed = new Counter('lt_track_failed'); // 跟踪到派单失败
export const trackTimeout = new Counter('lt_track_timeout'); // 跟踪到时限仍没有人接
export const payToAcceptMs = new Trend('lt_pay_to_accept_ms', true); // 付款被受理到轮询看到 accepted，精度受 TRACK_INTERVAL_MS 限制

// 附近门店场景（nearby.js）。
export const nearbyEmpty = new Rate('lt_nearby_empty'); // 200 里返回门店数为 0 的比例（只算 nearby 请求）
export const nearbyCount = new Trend('lt_nearby_count'); // 200 里返回的门店数
export const deliverableYes = new Rate('lt_deliverable_yes'); // 200 里 deliverable=true 的比例

// 抢券场景（claim.js）。
export const claimUsers = new Counter('lt_claim_users'); // 来领券的人次（一次迭代一个；重试不另算）
export const claimed = new Counter('lt_claimed'); // 领到了（200，含重试后领到的）
export const claimOkMs = new Trend('lt_claim_ok_ms', true); // 领到的那一次请求的耗时（只记 200；409 走的是短得多的路，混在一起看不出写入的耗时）
export const claimRetries = new Counter('lt_claim_retries'); // 5xx、超时之后带同一个幂等键重试的次数
export const claimGaveUp = new Counter('lt_claim_gave_up'); // 重试用完仍然没有确定的结果

// 攻击脚本（attack-*.js）：每个请求按结果计一次，标签 op（operationId）、outcome（见 ATTACK_OUTCOMES）。
export const attackCnt = new Counter('lt_attack');
export const ATTACK_OUTCOMES = ['pass', 'rejected', 'verify', 'unavailable', 'rate_limited', 'other_error'];
const ATTACK_OPS = ['createOrder', 'claimCoupon', 'payOrder'];

// 让 lt_attack 的子指标出现在汇总里（占位阈值，永远通过）；再加上不因 403 失败的 http_req_failed。
export function attackThresholds() {
  const out = { http_req_failed: ['rate<0.001'] };
  for (const o of ATTACK_OPS) for (const r of ATTACK_OUTCOMES) out[`lt_attack{op:${o},outcome:${r}}`] = ['count>=0'];
  return out;
}

// 用券下单场景（couponorder.js）。step 取值：claim、order、poll、pay、cancel；
// outcome 取值：ok、status_409、status_429、status_4xx、status_5xx、timeout（请求超时）、conn_error、bad_body、failed（订单落库失败）、poll_timeout、other_state。
export const coClaimed = new Counter('lt_co_claimed'); // 领到券（200 且拿到券号）
export const coSubmitted = new Counter('lt_co_submitted'); // 带券下单被受理（202）
export const coLanded = new Counter('lt_co_landed'); // 带券订单落库成功（pending_payment）
export const coPaid = new Counter('lt_co_paid'); // 支付被受理（202）
export const coCancelled = new Counter('lt_co_cancelled'); // 取消成功（200）
export const coFail = new Counter('lt_co_fail'); // 每一步的非成功结果，标签 step、outcome

export const CO_STEPS = ['claim', 'order', 'poll', 'pay', 'cancel'];
export const CO_OUTCOMES = [
  'status_409',
  'status_429',
  'status_4xx',
  'status_5xx',
  'timeout',
  'conn_error',
  'bad_body',
  'failed',
  'poll_timeout',
  'other_state',
];

// 把一次响应的状态码归成有限的结果类别（不含 2xx）。
export function coOutcome(res) {
  if (res.status === 0) return res.error_code === 1050 ? 'timeout' : 'conn_error';
  if (res.status === 409 || res.status === 429) return `status_${res.status}`;
  return res.status >= 500 ? 'status_5xx' : 'status_4xx';
}

// 原因码的有限集合。不在集合里的一律记成 OTHER，避免标签基数失控。
export const REASONS = [
  'RATE_LIMITED',
  'BACKLOGGED',
  'READ_BUSY',
  'INSUFFICIENT_STOCK',
  'PURCHASE_LIMIT_EXCEEDED',
  'IDEMPOTENCY_KEY_REUSED',
  'UNAVAILABLE',
  'DEADLINE_EXCEEDED',
  'STOCK_GATE_UNAVAILABLE',
  'ORDER_LANDING_UNAVAILABLE',
  'INVENTORY_UNAVAILABLE',
  'ORDER_QUEUE_UNAVAILABLE',
  'ORDER_UNAVAILABLE',
  'ARCHIVE_UNAVAILABLE',
  'ORDER_SHARD_UNAVAILABLE',
  'PAYMENT_UNAVAILABLE',
  'ORDER_INDEX_UNAVAILABLE',
  'FEATURE_DISABLED',
  'DISPATCH_NOT_OFFERED',
  'DISPATCH_NOT_FOUND',
  'OUT_OF_DELIVERY_RANGE',
  'STORE_NOT_FOUND',
  'STORE_MERCHANT_MISMATCH',
  'CITY_NOT_FOUND',
  'COUPON_SOLD_OUT',
  'COUPON_CLAIM_LIMIT_REACHED',
  'COUPON_BATCH_NOT_OPEN',
  'COUPON_BATCH_NOT_FOUND',
  'COUPON_UNAVAILABLE',
  'INVALID_ARGUMENT',
  'UNAUTHENTICATED',
  'NOT_FOUND',
  'FAILED_PRECONDITION',
  'TIMEOUT',
  'CONN_ERROR',
  'HTTP_5XX',
  'RISK_REJECTED',
  'RISK_VERIFY_REQUIRED',
  'RISK_UNAVAILABLE',
  'OTHER',
];
const REASON_SET = {};
for (const r of REASONS) REASON_SET[r] = true;

export function normReason(code) {
  return REASON_SET[code] ? code : 'OTHER';
}

export const OPS = [
  'listOrders',
  'createOrder',
  'getOrder',
  'cancelOrder',
  'payOrder',
  'getPayment',
  'getStock',
  'listMerchantOrders',
  'getDelivery',
  'reportRiderLocation',
  'getRiderDispatch',
  'acceptDispatch',
  'rejectDispatch',
  'completeDispatch',
  'listNearbyStores',
  'checkDelivery',
  'claimCoupon',
];

function opKeys() {
  const out = {};
  for (const o of OPS) out[`http_reqs{name:${o}}`] = ['count>=0'];
  return out;
}

function reasonKeys(extra) {
  const out = {};
  for (const r of REASONS) out[`lt_reason{reason:${r}${extra}}`] = ['count>=0'];
  // 限流和不认识的原因码按接口拆开，看是哪个接口被挡、哪个接口出了没见过的错误码。
  for (const r of ['RATE_LIMITED', 'OTHER']) {
    for (const o of OPS) out[`lt_reason{reason:${r},op:${o}}`] = ['count>=0'];
  }
  return out;
}

// 公共阈值：下单请求 p99 < 200ms；失败（5xx、超时、连接错误）比例 < 0.1%。
// 409 和 429 在 api.js 里登记为预期状态码，不进 http_req_failed。
// 带 count>=0 的条目是为了让带标签的子指标出现在汇总里（k6 只为有阈值的子指标统计），它们永远通过。
export function thresholds(extra = {}, base) {
  return Object.assign(
    base || {
      'http_req_duration{name:createOrder}': ['p(99)<200'],
      http_req_failed: ['rate<0.001'],
    },
    reasonKeys(''),
    opKeys(),
    extra,
  );
}

// 按组（A/B）拆开的子指标，用于 ratelimit。
export function groupThresholds(groups) {
  const out = {};
  for (const g of groups) {
    out[`lt_create{load_group:${g}}`] = ['count>=0'];
    out[`lt_accepted{load_group:${g}}`] = ['count>=0'];
    out[`lt_accept_ms{load_group:${g}}`] = ['p(99)>=0'];
    out[`http_req_duration{name:createOrder,load_group:${g}}`] = ['p(99)>=0'];
    out[`lt_reason{reason:RATE_LIMITED,load_group:${g}}`] = ['count>=0'];
    out[`lt_reason{reason:BACKLOGGED,load_group:${g}}`] = ['count>=0'];
  }
  return out;
}

// 所有场景共用的 options 片段。url 标签基数高，去掉；请求用 name 标签区分接口。
export function baseOptions(scenarios, extraThresholds = {}, baseThresholds) {
  return {
    scenarios,
    thresholds: thresholds(extraThresholds, baseThresholds),
    summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
    systemTags: [
      'proto',
      'status',
      'method',
      'name',
      'scenario',
      'expected_response',
      'error',
      'error_code',
      'check',
    ],
  };
}

// ---- 汇总 ----

function vals(data, key) {
  const m = data.metrics[key];
  if (!m) return null;
  return m.values || m;
}

function cnt(data, key) {
  const v = vals(data, key);
  return v && v.count !== undefined ? v.count : 0;
}

function ms(v) {
  return v === undefined || v === null ? '-' : `${v.toFixed(1)}ms`;
}

function trendLine(data, key) {
  const v = vals(data, key);
  if (!v) return '-';
  return `avg=${ms(v.avg)} med=${ms(v.med)} p90=${ms(v['p(90)'])} p95=${ms(v['p(95)'])} p99=${ms(v['p(99)'])} max=${ms(v.max)}`;
}

// 返回 handleSummary 要的 map：stdout 一份简短文本，summary.json 一份完整数据。
// opts.groups：按组拆分的场景（ratelimit）。
export function makeSummary(data, scenario, opts = {}) {
  if (opts.lines) return summaryOut(data, scenario, opts.lines(data));
  const L = [];
  const iters = cnt(data, 'iterations');
  const dropped = cnt(data, 'dropped_iterations');
  const secs = data.state && data.state.testRunDurationMs ? data.state.testRunDurationMs / 1000 : 0;
  L.push(`== k6 场景 ${scenario}  时长 ${secs.toFixed(1)}s ==`);
  L.push(`迭代数 ${iters}，因虚拟用户不够未发出的迭代 dropped_iterations=${dropped}${dropped > 0 ? '  [!] 实际速率低于目标，结果不可当作目标速率下的结果' : ''}`);
  const vu = vals(data, 'vus_max');
  if (vu) L.push(`vus_max=${vu.value !== undefined ? vu.value : vu.max}`);
  const reqs = vals(data, 'http_reqs');
  const failed = vals(data, 'http_req_failed');
  if (reqs) L.push(`http 请求 ${reqs.count}（${reqs.rate.toFixed(1)}/s），失败比例 ${failed ? (100 * (failed.rate !== undefined ? failed.rate : 0)).toFixed(3) : '-'}%（5xx、超时、连接错误及意外的 4xx；409/429 不算）`);
  L.push(`下单请求 http_req_duration{createOrder}: ${trendLine(data, 'http_req_duration{name:createOrder}')}`);
  L.push(`受理耗时 lt_accept_ms: ${trendLine(data, 'lt_accept_ms')}`);
  L.push(`落库耗时 lt_landing_ms: ${trendLine(data, 'lt_landing_ms')}`);
  L.push(
    `业务结果: 下单请求 ${cnt(data, 'lt_create')}  受理 ${cnt(data, 'lt_accepted')}  落库成功 ${cnt(data, 'lt_landed')}  落库失败 ${cnt(data, 'lt_order_failed')}  ` +
      `已支付(受理) ${cnt(data, 'lt_paid')}  已取消 ${cnt(data, 'lt_cancelled')}  轮询超时 ${cnt(data, 'lt_poll_timeout')}`,
  );
  const ops = [];
  for (const o of OPS) {
    const c = cnt(data, `http_reqs{name:${o}}`);
    if (c > 0) ops.push(`${o}=${c}`);
  }
  L.push(`各接口请求数: ${ops.join(' ')}`);
  const rs = [];
  for (const r of REASONS) {
    const c = cnt(data, `lt_reason{reason:${r}}`);
    if (c > 0) rs.push(`${r}=${c}`);
  }
  L.push(`原因码计数: ${rs.length > 0 ? rs.join(' ') : '无'}`);
  for (const g of opts.groups || []) {
    const cr = cnt(data, `lt_create{load_group:${g}}`);
    const ac = cnt(data, `lt_accepted{load_group:${g}}`);
    const rl = cnt(data, `lt_reason{reason:RATE_LIMITED,load_group:${g}}`);
    const bl = cnt(data, `lt_reason{reason:BACKLOGGED,load_group:${g}}`);
    const pct = (x) => (cr > 0 ? `${((100 * x) / cr).toFixed(1)}%` : '-');
    L.push(`组 ${g}: 下单请求 ${cr}  受理 ${ac}(${pct(ac)})  RATE_LIMITED ${rl}(${pct(rl)})  BACKLOGGED ${bl}(${pct(bl)})`);
    L.push(`组 ${g}: 下单请求耗时 ${trendLine(data, `http_req_duration{name:createOrder,load_group:${g}}`)}`);
    L.push(`组 ${g}: 受理耗时 ${trendLine(data, `lt_accept_ms{load_group:${g}}`)}`);
  }
  return summaryOut(data, scenario, L);
}

export { cnt, trendLine, vals };

// 公共的尾部：阈值结果、stdout 和 summary.json。
function summaryOut(data, scenario, L) {
  const th = [];
  for (const k of Object.keys(data.metrics)) {
    const t = data.metrics[k].thresholds;
    if (!t) continue;
    for (const e of Object.keys(t)) {
      if (e.indexOf('>=0') >= 0) continue; // 仅为产生子指标的占位阈值
      th.push(`${t[e].ok ? 'PASS' : 'FAIL'} ${k} ${e}`);
    }
  }
  L.push('阈值:');
  for (const x of th) L.push(`  ${x}`);
  L.push('');
  const full = Object.assign({}, data, { load_config: cfg });
  const out = { stdout: L.join('\n') };
  out[`${cfg.outDir}/summary.json`] = JSON.stringify(full);
  return out;
}

// 攻击脚本的汇总。ops：这个脚本发的接口；title：第一行的补充说明。
export function attackSummary(data, scenario, title, ops) {
  return makeSummary(data, scenario, {
    lines: (d) => {
      const L = [];
      const secs = d.state && d.state.testRunDurationMs ? d.state.testRunDurationMs / 1000 : 0;
      const dropped = cnt(d, 'dropped_iterations');
      L.push(`== k6 场景 ${scenario}  ${title}  时长 ${secs.toFixed(1)}s ==`);
      L.push(
        `迭代数 ${cnt(d, 'iterations')}，因虚拟用户不够未发出的迭代 dropped_iterations=${dropped}` +
          `${dropped > 0 ? '  [!] 实际速率低于目标，结果不可当作目标速率下的结果' : ''}`,
      );
      const reqs = vals(d, 'http_reqs');
      const failed = vals(d, 'http_req_failed');
      if (reqs) {
        L.push(
          `http 请求 ${reqs.count}（${reqs.rate.toFixed(1)}/s），失败比例 ` +
            `${failed && failed.rate !== undefined ? (100 * failed.rate).toFixed(3) : '-'}%` +
            `（5xx、超时、连接错误及意外的 4xx；风控的 403、RISK_UNAVAILABLE 的 503、409、429 不算）`,
        );
      }
      for (const o of ops) {
        const parts = ATTACK_OUTCOMES.map((r) => `${r}=${cnt(d, `lt_attack{op:${o},outcome:${r}}`)}`);
        L.push(`${o}: ${parts.join(' ')}`);
        L.push(`${o} 耗时 http_req_duration: ${trendLine(d, `http_req_duration{name:${o}}`)}`);
      }
      const rs = [];
      for (const r of REASONS) {
        const n = cnt(d, `lt_reason{reason:${r}}`);
        if (n > 0) rs.push(`${r}=${n}`);
      }
      L.push(`原因码计数: ${rs.length > 0 ? rs.join(' ') : '无'}`);
      return L;
    },
  });
}
