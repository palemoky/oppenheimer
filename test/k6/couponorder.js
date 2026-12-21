// 场景“领券、用券下单、支付或取消”：给券服务的故障实验当背景流量（断开券服务的库或 Kafka 时，券正在核销、退回）。
// 一次迭代是一个新用户（USER_BASE + (迭代序号 mod USER_COUNT)，和 claim 一样）：
//   1. 领一张 BATCH_ID 批次的券；没领到（不是 200）就按状态码计数，迭代结束；
//   2. 带这张券（user_coupon_id）下一单，买 QUANTITY 件、SKU 从 SKUS 里均匀挑；
//   3. 轮询到订单离开 creating，记它落成了 pending_payment 还是 failed（券不能用）或超时；
//   4. 落库成功的订单随机等 0 到 SETTLE_DELAY_MAX 秒，然后按 PAY_RATIO 支付（券核销），其余取消（券退回）。
// 等的时候虚拟用户是占着的：MAX_VUS 至少要有 RATE × SETTLE_DELAY_MAX / 2 再加平时的余量，不够时看 dropped_iterations。
// 到达速率沿用 RATE、DURATION、STAGES、RAMP（和 claim 一样）。事后要核对的是“券用了订单没成”“订单取消了券没退”都不出现。
// 订单金额（SKU 价格 x QUANTITY）要达到券的门槛，批次的券要够每次迭代一张，这两件由调用方保证。
import exec from 'k6/execution';
import { sleep } from 'k6';
import { arrival, bindRun, cfg, claim, couponOrder, setupRun } from './lib/config.js';
import * as api from './lib/api.js';
import * as m from './lib/metrics.js';
import { uniformSku } from './lib/pick.js';

if (!couponOrder.batchId) throw new Error('BATCH_ID 必填，例如 BATCH_ID=9');

// 占位阈值（永远通过），让带标签的子指标出现在汇总里。
function coSubThresholds() {
  const out = { 'http_req_duration{name:claimCoupon}': ['p(99)>=0'] };
  for (const step of m.CO_STEPS) {
    for (const o of m.CO_OUTCOMES) out[`lt_co_fail{step:${step},outcome:${o}}`] = ['count>=0'];
  }
  return out;
}

export const options = m.baseOptions(
  {
    couponorder:
      cfg.stages.length > 0
        ? arrival({})
        : arrival({
            stages: [
              { target: cfg.rate, duration: claim.ramp },
              { target: cfg.rate, duration: cfg.duration },
            ],
            startRate: 0,
          }),
  },
  coSubThresholds(),
  {
    // 故障实验里请求失败是预期的，这里只留一个宽松的下限，不拿它判通过。
    http_req_failed: ['rate<1'],
  },
);

export function setup() {
  return setupRun('couponorder');
}

function fail(step, outcome) {
  m.coFail.add(1, { step, outcome });
}

export default function (data) {
  bindRun(data);
  const user = cfg.userBase + (exec.scenario.iterationInTest % cfg.userCount);

  // 1. 领券
  const cres = api.claimCoupon(user, couponOrder.batchId, api.nextKey());
  if (cres.status !== 200) {
    fail('claim', m.coOutcome(cres));
    return;
  }
  let couponId = '';
  try {
    couponId = String(JSON.parse(cres.body).user_coupon_id || '');
  } catch (e) {
    couponId = '';
  }
  if (couponId === '') {
    fail('claim', 'bad_body');
    return;
  }
  m.coClaimed.add(1);

  // 2. 带券下单
  const o = api.placeOrder(user, uniformSku(), couponOrder.quantity, undefined, undefined, couponId);
  if (o.orderId === null) {
    fail('order', m.coOutcome(o.res));
    return;
  }
  m.coSubmitted.add(1);

  // 3. 等落库
  const st = api.pollLanded(user, o.orderId, o.acceptedAtMs);
  if (st !== 'pending_payment') {
    fail('poll', st === 'failed' ? 'failed' : st === 'timeout' ? 'poll_timeout' : 'other_state');
    return;
  }
  m.coLanded.add(1);

  // 4. 支付（券核销）或取消（券退回）
  if (couponOrder.settleDelayMax > 0) sleep(Math.random() * couponOrder.settleDelayMax);
  if (Math.random() < cfg.payRatio) {
    const res = api.payOrder(user, o.orderId);
    if (res.status === 202) m.coPaid.add(1);
    else fail('pay', m.coOutcome(res));
  } else {
    const res = api.cancelOrder(user, o.orderId);
    if (res.status === 200) m.coCancelled.add(1);
    else fail('cancel', m.coOutcome(res));
  }
}

export function handleSummary(data) {
  return m.makeSummary(data, 'couponorder', {
    lines: (d) => {
      const L = [];
      const c = (k) => m.cnt(d, k);
      const dropped = c('dropped_iterations');
      const secs = d.state && d.state.testRunDurationMs ? d.state.testRunDurationMs / 1000 : 0;
      L.push(`== k6 场景 couponorder  批次 ${couponOrder.batchId}  时长 ${secs.toFixed(1)}s ==`);
      L.push(
        `迭代数 ${c('iterations')}，因虚拟用户不够未发出的迭代 dropped_iterations=${dropped}` +
          `${dropped > 0 ? '  [!] 实际速率低于目标，结果不可当作目标速率下的结果' : ''}`,
      );
      const reqs = m.vals(d, 'http_reqs');
      if (reqs) L.push(`http 请求 ${reqs.count}（${reqs.rate.toFixed(1)}/s）`);
      L.push(
        `流程: 领到券 ${c('lt_co_claimed')}  带券下单受理 ${c('lt_co_submitted')}  落库成功 ${c('lt_co_landed')}  ` +
          `已支付(受理) ${c('lt_co_paid')}  已取消 ${c('lt_co_cancelled')}`,
      );
      L.push(`受理耗时 lt_accept_ms: ${m.trendLine(d, 'lt_accept_ms')}`);
      L.push(`落库耗时 lt_landing_ms: ${m.trendLine(d, 'lt_landing_ms')}`);
      for (const step of m.CO_STEPS) {
        const xs = [];
        for (const o of m.CO_OUTCOMES) {
          const n = c(`lt_co_fail{step:${step},outcome:${o}}`);
          if (n > 0) xs.push(`${o}=${n}`);
        }
        L.push(`失败 ${step}: ${xs.length > 0 ? xs.join(' ') : '无'}`);
      }
      const rs = [];
      for (const r of m.REASONS) {
        const n = c(`lt_reason{reason:${r}}`);
        if (n > 0) rs.push(`${r}=${n}`);
      }
      L.push(`原因码计数: ${rs.length > 0 ? rs.join(' ') : '无'}`);
      return L;
    },
  });
}
