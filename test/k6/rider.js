// 场景“模拟骑手”：一次运行里两个场景同时跑。
//   riders：RIDERS 名骑手各自每 REPORT_INTERVAL_S 秒上报一次位置；应答说有单就取单，按比例接、拒、不理，接单超过 DELIVER_S 秒送达。
//   orders（ORDER_RATE=0 时没有这个场景，只跑骑手）：每秒 ORDER_RATE 个带配送的订单：下单 -> 轮询到落库 -> 支付；抽样一部分继续轮询配送进展到有人接单，记付款到接单的耗时。
//
// 开环：骑手场景的到达率是 RIDERS 个迭代 / REPORT_INTERVAL_S 秒，第 i 次迭代轮转取第 i % RIDERS 名骑手。
// 骑手的状态一律以服务端的答复为准，k6 的虚拟用户之间不共享内存状态（也不能共享）。
// 每个请求带 X-Forwarded-For（骑手号、用户号算出的固定假地址），gateway 要配 TRUSTED_PROXIES 信任压测机，见 README。
import exec from 'k6/execution';
import { sleep } from 'k6';
import { SharedArray } from 'k6/data';
import { bindRun, cfg, rider as rc, setupRun } from './lib/config.js';
import * as api from './lib/api.js';
import * as m from './lib/metrics.js';
import { uniformUser } from './lib/pick.js';

cfg.spoofAddr = true;

// 数据文件：location-seed -k6-out 写的 {riders:[[id,city,lat,lng]], stores:[[id,merchant,lat,lng]]}。
// SharedArray 让所有虚拟用户共用一份数据，按下标取一行时才解析那一行（5 万名骑手 x 上万个虚拟用户不会各拷一份）。
const skusOf = {}; // 商家 -> [SKU]
for (const sku of Object.keys(rc.skuMerchants)) {
  const mer = rc.skuMerchants[sku];
  (skusOf[mer] = skusOf[mer] || []).push(sku);
}
const riders = new SharedArray('riders', () => JSON.parse(open(rc.dataFile)).riders);
// 只用商家有对应 SKU 的门店（订单的门店所属商家必须等于 SKU 所属的商家）。
const stores = new SharedArray('stores', () => JSON.parse(open(rc.dataFile)).stores.filter((s) => skusOf[s[1]]));
if (riders.length < rc.riders) {
  throw new Error(`数据文件里只有 ${riders.length} 名骑手，RIDERS=${rc.riders}（用 location-seed -riders 灌更多）`);
}
if (stores.length === 0) {
  throw new Error('数据文件里没有商家和 SKU_MERCHANTS 对得上的门店（检查 SKU_MERCHANTS 和 location-seed -merchants）');
}

// "1m30s" -> 秒
function parseDurationS(s) {
  let total = 0;
  const re = /(\d+(?:\.\d+)?)(h|m|s)/g;
  let x;
  while ((x = re.exec(s)) !== null) total += Number(x[1]) * { h: 3600, m: 60, s: 1 }[x[2]];
  if (total <= 0) throw new Error(`DURATION=${s} 无法解析（形如 2m、90s、1m30s）`);
  return total;
}

const withOrders = rc.orderRate > 0;
if (rc.orderRate < 0) throw new Error('ORDER_RATE 不能小于 0');
const perSec = rc.riders / rc.reportIntervalS;
const orderStartS = withOrders ? Number(__ENV.ORDER_START_S || rc.reportIntervalS) : 0; // 订单晚一个上报周期开始，等骑手先上线
// 订单停了之后骑手再多跑一会儿，让最后的订单被接、被送：默认 送达等待 + 3 个上报周期 + 15 秒（一轮接单超时）
// 没有订单时不需要等：骑手只跑 DURATION。
const drainS = withOrders ? Number(__ENV.DRAIN_S || Math.ceil(rc.deliverS + 3 * rc.reportIntervalS + 15)) : 0;
const durS = parseDurationS(cfg.duration);

const scenarios = {
  riders: {
    executor: 'constant-arrival-rate',
    exec: 'riderTick',
    rate: rc.riders,
    timeUnit: `${rc.reportIntervalS}s`,
    duration: `${Math.ceil(durS + orderStartS + drainS)}s`,
    preAllocatedVUs: rc.maxVUs || Math.ceil(perSec / 4) + 20,
    maxVUs: rc.maxVUs || Math.ceil(perSec * 2) + 50,
  },
};
// constant-arrival-rate 的 rate 必须大于 0，ORDER_RATE=0 时不建订单场景。
if (withOrders) {
  scenarios.orders = {
    executor: 'constant-arrival-rate',
    exec: 'orderTick',
    rate: rc.orderRate,
    timeUnit: '1s',
    startTime: `${orderStartS}s`,
    duration: cfg.duration,
    preAllocatedVUs: rc.maxVUs || Math.ceil(rc.orderRate * 4) + 20,
    maxVUs: rc.maxVUs || Math.ceil(rc.orderRate * (2 + rc.trackRatio * rc.trackTimeoutS)) + 50,
  };
}

// 只属于订单的阈值（占位）：没有订单场景就没有样本，不加。
const thresholds = {
  'lt_rider_report_accepted': ['rate>=0'],
  'http_req_duration{name:reportRiderLocation}': ['p(99)<2000'],
  'http_req_duration{name:getRiderDispatch}': ['p(99)>=0'],
};
if (withOrders) {
  thresholds.lt_pay_to_accept_ms = ['p(99)>=0'];
  thresholds['http_req_duration{name:createOrder}'] = ['p(99)>=0'];
}

export const options = m.baseOptions(
  scenarios,
  thresholds,
  // 不沿用下单场景的 p99<200ms：这里的下单带配送，且小规模试跑不该因为一个延迟阈值失败。5xx、超时才算失败。
  { http_req_failed: ['rate<0.01'] },
);

export function setup() {
  return setupRun('rider');
}

// FNV-1a，把字符串变成 [0,1) 的数。同一单同一轮同一名骑手的决定每次一样：
// 选了“不理”的单，骑手下一次上报看到它还是不理，等 15 秒超时改派，而不是掷一次骰子不行再掷一次。
function unit(str) {
  let h = 2166136261;
  for (let i = 0; i < str.length; i++) {
    h ^= str.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return (h >>> 0) / 4294967296;
}

function parseTime(s) {
  let t = Date.parse(s);
  if (Number.isNaN(t)) t = Date.parse(s.replace(/(\.\d{3})\d+/, '$1')); // 纳秒精度的小数部分
  return t;
}

// ---- 骑手 ----

export function riderTick(d) {
  bindRun(d);
  const i = exec.scenario.iterationInTest;
  const idx = i % rc.riders;
  const round = Math.floor(i / rc.riders);
  const r = riders[idx];
  const rd = { id: r[0], city: r[1] };
  // 在初始位置附近缓慢移动：每轮最多几十米，不同骑手的相位不同。
  const lat = r[2] + 0.0004 * Math.sin(round * 0.5 + idx * 0.37);
  const lng = r[3] + 0.0004 * Math.cos(round * 0.5 + idx * 0.61);

  const { res, ack } = api.reportLocation(rd, lat, lng, Date.now());
  m.riderReports.add(1);
  if (res.status !== 200 || !ack) return;
  m.riderReportAccepted.add(ack.accepted);
  if (!ack.has_dispatch) return;

  const g = api.getRiderDispatch(rd);
  m.dispatchGets.add(1);
  const dp = g.dispatch;
  if (g.res.status !== 200 || !dp) return;
  const oid = String(dp.order_id);

  if (dp.status === 'offered') {
    const u = unit(`${oid}:${dp.attempt}:${rd.id}`);
    if (u < rc.acceptRatio) {
      const a = api.acceptDispatch(rd, oid, dp.attempt);
      if (a.status === 204) m.dispatchAccepts.add(1);
      else if (a.status === 409) m.dispatchNotOffered.add(1);
    } else if (u < rc.acceptRatio + rc.rejectRatio) {
      const a = api.rejectDispatch(rd, oid, dp.attempt);
      if (a.status === 204) m.dispatchRejects.add(1);
      else if (a.status === 409) m.dispatchNotOffered.add(1);
    } else {
      m.dispatchIgnored.add(1);
    }
  } else if (dp.status === 'accepted') {
    const since = Date.now() - parseTime(dp.update_time);
    if (since >= rc.deliverS * 1000) {
      const c = api.completeDispatch(rd, oid);
      if (c.status === 204) m.dispatchCompletes.add(1);
      else if (c.status === 409) m.dispatchNotOffered.add(1);
    }
  }
}

// ---- 订单 ----

function deliveryFor() {
  const s = stores[Math.floor(Math.random() * stores.length)]; // 取一次，解析一行
  const skus = skusOf[s[1]];
  const sku = skus[Math.floor(Math.random() * skus.length)];
  // 收货地址在门店 80 米以内：配送范围至少有 600 米，一定在范围里。
  const dist = 80 * Math.sqrt(Math.random());
  const ang = Math.random() * 2 * Math.PI;
  const lat = s[2] + (dist * Math.cos(ang)) / 111320;
  const lng = s[3] + (dist * Math.sin(ang)) / (111320 * Math.cos((s[2] * Math.PI) / 180));
  return { sku, delivery: { store_id: String(s[0]), destination: { lat, lng } } };
}

export function orderTick(d) {
  bindRun(d);
  const user = uniformUser();
  const { sku, delivery } = deliveryFor();
  const o = api.placeOrder(user, sku, 1, undefined, delivery);
  if (o.orderId === null) return;
  const st = api.pollLanded(user, o.orderId, o.acceptedAtMs);
  if (st !== 'pending_payment') return;
  const pay = api.payOrder(user, o.orderId);
  if (pay.status !== 202) return;
  m.deliveryOrders.add(1);
  const paidAt = Date.now();
  if (Math.random() >= rc.trackRatio) return;

  // 抽样跟踪：轮询配送进展到有人接单（或者已经送达）、派单失败、或者超时。
  const deadline = paidAt + rc.trackTimeoutS * 1000;
  for (;;) {
    sleep(rc.trackIntervalMs / 1000);
    const { res, delivery: dv } = api.getDelivery(user, o.orderId);
    if (res.status === 200 && dv) {
      if (dv.status === 'accepted' || dv.status === 'delivered') {
        m.payToAcceptMs.add(Date.now() - paidAt);
        m.trackAccepted.add(1);
        return;
      }
      if (dv.status === 'failed') {
        m.trackFailed.add(1);
        return;
      }
    } else if (res.status === 429) {
      const ra = Number(res.headers['Retry-After']);
      if (ra > 0) sleep(ra);
    }
    if (Date.now() >= deadline) {
      m.trackTimeout.add(1);
      return;
    }
  }
}

// ---- 汇总 ----

export function handleSummary(data) {
  return m.makeSummary(data, 'rider', {
    lines(data) {
      const L = [];
      const secs = data.state && data.state.testRunDurationMs ? data.state.testRunDurationMs / 1000 : 0;
      L.push(`== k6 场景 rider  时长 ${secs.toFixed(1)}s  骑手 ${rc.riders}（每 ${rc.reportIntervalS}s 一次，目标 ${perSec.toFixed(1)}/s）${withOrders ? `订单 ${rc.orderRate}/s` : '无订单(ORDER_RATE=0)'} ==`);
      const dropped = m.cnt(data, 'dropped_iterations');
      L.push(`迭代数 ${m.cnt(data, 'iterations')}，dropped_iterations=${dropped}${dropped > 0 ? '  [!] 实际速率低于目标，结果不可当作目标速率下的结果' : ''}`);
      const vu = m.vals(data, 'vus_max');
      if (vu) L.push(`vus_max=${vu.value !== undefined ? vu.value : vu.max}`);
      const reqs = m.vals(data, 'http_reqs');
      const failed = m.vals(data, 'http_req_failed');
      if (reqs) L.push(`http 请求 ${reqs.count}（${reqs.rate.toFixed(1)}/s），失败比例 ${failed ? (100 * failed.rate).toFixed(3) : '-'}%（5xx、超时、连接错误及意外的 4xx；409/429 不算）`);
      const rep = m.cnt(data, 'lt_rider_reports');
      const acc = m.vals(data, 'lt_rider_report_accepted');
      L.push(`上报 ${rep}（${secs > 0 ? (rep / secs).toFixed(1) : '-'}/s），被接受的比例 ${acc ? (100 * acc.rate).toFixed(1) : '-'}%`);
      L.push(`上报耗时 reportRiderLocation: ${m.trendLine(data, 'http_req_duration{name:reportRiderLocation}')}`);
      L.push(`取单耗时 getRiderDispatch: ${m.trendLine(data, 'http_req_duration{name:getRiderDispatch}')}`);
      L.push(
        `骑手动作: 取单 ${m.cnt(data, 'lt_dispatch_gets')}  接单 ${m.cnt(data, 'lt_dispatch_accepts')}  拒绝 ${m.cnt(data, 'lt_dispatch_rejects')}  ` +
          `不理(看到的次数) ${m.cnt(data, 'lt_dispatch_ignored')}  送达 ${m.cnt(data, 'lt_dispatch_completes')}  ` +
          `DISPATCH_NOT_OFFERED(接晚了，正常) ${m.cnt(data, 'lt_dispatch_not_offered')}`,
      );
      if (withOrders) {
        L.push(
          `订单: 下单请求 ${m.cnt(data, 'lt_create')}  受理 ${m.cnt(data, 'lt_accepted')}  落库成功 ${m.cnt(data, 'lt_landed')}  落库失败 ${m.cnt(data, 'lt_order_failed')}  ` +
            `付款受理(带配送) ${m.cnt(data, 'lt_delivery_orders')}  轮询超时 ${m.cnt(data, 'lt_poll_timeout')}`,
        );
        L.push(`下单耗时 createOrder: ${m.trendLine(data, 'http_req_duration{name:createOrder}')}`);
        L.push(
          `抽样跟踪: 有人接单 ${m.cnt(data, 'lt_track_accepted')}  派单失败 ${m.cnt(data, 'lt_track_failed')}  到时限仍没人接 ${m.cnt(data, 'lt_track_timeout')}`,
        );
        L.push(`付款到接单 lt_pay_to_accept_ms: ${m.trendLine(data, 'lt_pay_to_accept_ms')}`);
      }
      const ops = [];
      for (const o of m.OPS) {
        const c = m.cnt(data, `http_reqs{name:${o}}`);
        if (c > 0) ops.push(`${o}=${c}`);
      }
      L.push(`各接口请求数: ${ops.join(' ')}`);
      const rs = [];
      for (const r of m.REASONS) {
        const c = m.cnt(data, `lt_reason{reason:${r}}`);
        if (c > 0) rs.push(`${r}=${c}`);
      }
      L.push(`原因码计数: ${rs.length > 0 ? rs.join(' ') : '无'}`);
      for (const r of ['RATE_LIMITED', 'OTHER']) {
        const by = [];
        for (const o of m.OPS) {
          const c = m.cnt(data, `lt_reason{reason:${r},op:${o}}`);
          if (c > 0) by.push(`${o}=${c}`);
        }
        if (by.length > 0) L.push(`  ${r} 按接口: ${by.join(' ')}`);
      }
      const all = m.cnt(data, 'http_reqs');
      const rl = m.cnt(data, 'lt_reason{reason:RATE_LIMITED}');
      L.push(`429(RATE_LIMITED) 占全部请求 ${all > 0 ? ((100 * rl) / all).toFixed(1) : '-'}%`);
      return L;
    },
  });
}
