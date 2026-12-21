// 集中读取环境变量。所有场景和 lib 只从这里拿配置。
// k6 的每个虚拟用户各有一份模块状态；这里的值在初始化阶段算好，运行中不再改（runId 除外，见 bindRun）。

const env = __ENV;

const USER_LIMIT = 1099511627776; // 2^40：对账工具把 >= 2^40 的用户号当作造数排除

function str(name, def) {
  const v = env[name];
  return v === undefined || v === '' ? def : v;
}

function num(name, def) {
  const v = env[name];
  if (v === undefined || v === '') return def;
  const n = Number(v);
  if (!Number.isFinite(n)) throw new Error(`${name}=${v} 不是数字`);
  return n;
}

function list(name, def) {
  return str(name, def)
    .split(',')
    .map((s) => s.trim())
    .filter((s) => s !== '');
}

// "100:3m,125:3m" -> [{target:100,duration:'3m'},...]
function parseStages(s) {
  if (!s) return [];
  return s.split(',').map((part) => {
    const [t, d] = part.trim().split(':');
    const target = Number(t);
    if (!Number.isFinite(target) || !d) throw new Error(`STAGES 格式错误: ${part}（应为 速率:时长）`);
    return { target, duration: d };
  });
}

const stages = parseStages(env.STAGES);
const rate = num('RATE', 20);
const peak = stages.length > 0 ? Math.max(...stages.map((x) => x.target)) : rate;

export const cfg = {
  baseUrl: str('BASE_URL', 'http://127.0.0.1:8080').replace(/\/+$/, ''),
  hostHeader: str('HOST_HEADER', ''),
  runIdEnv: str('RUN_ID', ''),
  runId: str('RUN_ID', ''), // 默认值在 setup 里生成，见 setupRun / bindRun
  userBase: num('USER_BASE', 549755813888), // 2^39
  userCount: num('USER_COUNT', 1000000),
  skus: list('SKUS', '1001,1002'),
  merchants: list('MERCHANTS', '1,2'),
  rate,
  duration: str('DURATION', '30s'),
  stages,
  peakRate: peak,
  maxVUs: num('MAX_VUS', Math.max(50, Math.ceil(peak * 2))),
  preVUs: num('PRE_VUS', 0), // 0 表示按峰值速率估算
  pollIntervalMs: num('POLL_INTERVAL_MS', 200),
  pollMaxIntervalMs: num('POLL_MAX_INTERVAL_MS', 2000),
  pollBackoff: Math.max(num('POLL_BACKOFF', 2), 1),
  pollTimeoutMs: num('POLL_TIMEOUT_MS', 10000),
  payRatio: num('PAY_RATIO', 0.5),
  cancelRatio: num('CANCEL_RATIO', 0.2),
  reqTimeout: str('REQ_TIMEOUT', '10s'),
  outDir: str('OUT_DIR', '.'),
  spoofAddr: false, // rider 场景置 true：每个请求带按骑手号/用户号算出的 X-Forwarded-For（见 api.js）
};

// 抢券场景（claim.js）的配置。
export const claim = {
  batchId: str('BATCH_ID', ''),
  ramp: str('RAMP', '5s'),
  // 这一比例的迭代不用自己的用户号，而用上一个迭代的：同一个人带着不同的幂等键几乎同时再点一次。
  dupRatio: num('DUP_RATIO', 0),
  // 5xx、超时之后带同一个幂等键最多再试几次。
  retries: num('CLAIM_RETRIES', 2),
  retryBaseMs: num('CLAIM_RETRY_BASE_MS', 200),
};
if (claim.dupRatio < 0 || claim.dupRatio > 1) throw new Error('DUP_RATIO 必须在 [0, 1]');
if (!Number.isInteger(claim.retries) || claim.retries < 0) throw new Error('CLAIM_RETRIES 必须是不小于 0 的整数');

// 用券下单场景（couponorder.js）的配置。领券用的速率、时长、用户号范围沿用 RATE、DURATION、STAGES、USER_*。
export const couponOrder = {
  // 批次和 claim 用同一个变量 BATCH_ID。
  batchId: claim.batchId,
  quantity: num('QUANTITY', 1),
  // 订单落库之后随机等 0 到这么多秒再支付或取消。大于 0 时任何时刻都有一批锁着券、还没有结局的订单，
  // 故障实验要的就是它们在故障期间结局。0 表示不等。
  settleDelayMax: num('SETTLE_DELAY_MAX', 0),
};
if (couponOrder.settleDelayMax < 0) throw new Error('SETTLE_DELAY_MAX 不能是负数');
if (!Number.isInteger(couponOrder.quantity) || couponOrder.quantity < 1) throw new Error('QUANTITY 必须是不小于 1 的整数');
if (cfg.payRatio < 0 || cfg.payRatio > 1) throw new Error('PAY_RATIO 必须在 [0, 1]');

// 骑手场景（rider.js）的配置。
const sm = str('SKU_MERCHANTS', '1001:1,1002:1');
export const rider = {
  dataFile: str('DATA_FILE', '/data/rider.json'),
  riders: num('RIDERS', 2000),
  reportIntervalS: num('REPORT_INTERVAL_S', 5),
  acceptRatio: num('ACCEPT_RATIO', 0.85),
  rejectRatio: num('REJECT_RATIO', 0.1),
  deliverS: num('DELIVER_S', 20),
  orderRate: num('ORDER_RATE', 5),
  trackRatio: num('TRACK_RATIO', 0.2),
  trackTimeoutS: num('TRACK_TIMEOUT_S', 60),
  trackIntervalMs: num('TRACK_INTERVAL_MS', 500),
  maxVUs: num('MAX_VUS', 0), // 0 表示按速率估算
  // SKU 属于哪个商家：1001:1,1002:2 -> {1001: 1, 1002: 2}
  skuMerchants: Object.fromEntries(
    sm.split(',').map((x) => x.trim()).filter((x) => x !== '').map((x) => {
      const [k, v] = x.split(':');
      if (!k || !v) throw new Error(`SKU_MERCHANTS 格式错误: ${x}（应为 SKU:商家）`);
      return [k, Number(v)];
    }),
  ),
};
// 附近门店场景（nearby.js）的配置。
export const nearby = {
  dataFile: rider.dataFile,
  deliverableRatio: num('DELIVERABLE_RATIO', 0.2),
  jitterM: num('JITTER_M', 300),
  limit: num('NEARBY_LIMIT', 20),
  // "500:0.6,3000:0.3,10000:0.1" -> [{radius:500, weight:0.6}, ...]
  radiusMix: str('RADIUS_MIX', '500:0.6,3000:0.3,10000:0.1')
    .split(',')
    .map((x) => x.trim())
    .filter((x) => x !== '')
    .map((x) => {
      const [r, w] = x.split(':');
      const radius = Number(r);
      const weight = Number(w);
      if (!(radius > 0 && radius <= 10000) || !(weight > 0)) {
        throw new Error(`RADIUS_MIX 格式错误: ${x}（应为 半径米:权重，半径在 (0, 10000]，权重大于 0）`);
      }
      return { radius, weight };
    }),
};
if (nearby.radiusMix.length === 0) throw new Error('RADIUS_MIX 不能为空');
if (nearby.deliverableRatio < 0 || nearby.deliverableRatio > 1) throw new Error('DELIVERABLE_RATIO 必须在 [0, 1]');
if (!Number.isInteger(nearby.limit) || nearby.limit < 1 || nearby.limit > 100) throw new Error('NEARBY_LIMIT 必须是 1 到 100 的整数');
if (nearby.jitterM < 0) throw new Error('JITTER_M 不能小于 0');

if (rider.riders < 1) throw new Error('RIDERS 至少是 1');
if (rider.reportIntervalS <= 0) throw new Error('REPORT_INTERVAL_S 必须大于 0');
if (rider.acceptRatio + rider.rejectRatio > 1) throw new Error('ACCEPT_RATIO + REJECT_RATIO 不能超过 1');

// 用户号必须落在对账范围内：超出 2^40 的订单会被对账工具当作造数排除。
if (cfg.userBase + cfg.userCount > USER_LIMIT) {
  throw new Error(
    `USER_BASE + USER_COUNT = ${cfg.userBase + cfg.userCount} 超过 2^40 (${USER_LIMIT})：` +
      `用户号 >= 2^40 的订单不会被对账。请调小 USER_BASE 或 USER_COUNT`,
  );
}
if (cfg.skus.length === 0) throw new Error('SKUS 不能为空');
if (cfg.payRatio + cfg.cancelRatio > 1) throw new Error('PAY_RATIO + CANCEL_RATIO 不能超过 1');

function pad(n) {
  return n < 10 ? `0${n}` : `${n}`;
}

// 形如 20261117T150600-order
export function newRunId(scenario) {
  const d = new Date();
  const ts =
    `${d.getUTCFullYear()}${pad(d.getUTCMonth() + 1)}${pad(d.getUTCDate())}T` +
    `${pad(d.getUTCHours())}${pad(d.getUTCMinutes())}${pad(d.getUTCSeconds())}`;
  return `${ts}-${scenario}`;
}

// RUN_ID 没设时，所有虚拟用户必须用同一个值，所以只在 setup（全局只跑一次）里生成，
// 通过 setup 的返回值传给每个虚拟用户，在 default 函数开头用 bindRun 绑定。
export function setupRun(scenario) {
  return { runId: cfg.runIdEnv || newRunId(scenario) };
}

export function bindRun(data) {
  cfg.runId = data.runId;
}

// 开环 executor：给了 STAGES 用 ramping-arrival-rate，否则用 constant-arrival-rate。
// o: {rate, duration, stages, startRate, exec, maxVUs, preVUs}，缺省取 cfg。
export function arrival(o = {}) {
  const st = o.stages !== undefined ? o.stages : cfg.stages;
  const r = o.rate !== undefined ? o.rate : cfg.rate;
  const peakRate = st.length > 0 ? Math.max(...st.map((x) => x.target)) : r;
  const maxVUs = o.maxVUs !== undefined ? o.maxVUs : cfg.maxVUs;
  const pre = Math.min(maxVUs, o.preVUs || cfg.preVUs || Math.max(20, Math.ceil(peakRate / 2)));
  const s =
    st.length > 0
      ? {
          executor: 'ramping-arrival-rate',
          startRate: o.startRate !== undefined ? o.startRate : st[0].target,
          timeUnit: '1s',
          stages: st,
          preAllocatedVUs: pre,
          maxVUs,
        }
      : {
          executor: 'constant-arrival-rate',
          rate: r,
          timeUnit: '1s',
          duration: o.duration || cfg.duration,
          preAllocatedVUs: pre,
          maxVUs,
        };
  if (o.exec) s.exec = o.exec;
  return s;
}

// 攻击脚本（attack-*.js）的配置。攻击的账号都在 ATTACK_USER_BASE 起的 100 万个号里，三个脚本各用互不重叠的一段：
// order 用 [0, 10 万)，claim 用 [10 万, 90 万)，pay 用 [90 万, 100 万)，偏移相对 ATTACK_USER_BASE。
export const attack = {
  userBase: num('ATTACK_USER_BASE', 9000000000),
  attackers: num('ATTACKERS', 20),
  devices: num('DEVICES', 5),
  pays: num('PAYS_PER_ORDER', 3),
  segments: {
    order: { offset: 0, count: 100000 },
    claim: { offset: 100000, count: 800000 },
    pay: { offset: 900000, count: 100000 },
  },
};
if (!Number.isInteger(attack.userBase) || attack.userBase < 0 || attack.userBase + 1000000 > USER_LIMIT) {
  throw new Error('ATTACK_USER_BASE 必须是非负整数，且 ATTACK_USER_BASE + 1000000 不超过 2^40');
}
if (!Number.isInteger(attack.attackers) || attack.attackers < 1) throw new Error('ATTACKERS 至少是 1');
if (!Number.isInteger(attack.devices) || attack.devices < 1) throw new Error('DEVICES 至少是 1');
if (!Number.isInteger(attack.pays) || attack.pays < 1) throw new Error('PAYS_PER_ORDER 至少是 1');

// 攻击脚本：第 i 个账号的用户号，落在 seg 这一段里（超出段长时转回来）。
export function attackUser(seg, i) {
  const s = attack.segments[seg];
  return attack.userBase + s.offset + (i % s.count);
}
