// 场景“抢券”：所有人领同一个批次（BATCH_ID，必填）的券。
// 到达速率在 RAMP（默认 5s）内从 0 升到 RATE，保持 DURATION；给了 STAGES 时按阶梯走（RAMP、RATE、DURATION 不起作用）。
//
// 一次迭代是一个人来领一张：第 i 次迭代的用户是 USER_BASE + (i mod USER_COUNT)，所以
//   - 迭代数不超过 USER_COUNT 时每个人只来一次，量到的是“每个请求都是一次写入”的吞吐（批次的总量要给够）；
//   - 迭代数超过 USER_COUNT 时转回来的人再领，按批次的每人限领得到 COUPON_CLAIM_LIMIT_REACHED。
// DUP_RATIO 这一比例的迭代改用上一个迭代的用户号、带不同的幂等键：同一个人几乎同时点两次。
//
// 200、409（领完了、到上限了）是确定的结果。5xx 和超时之后带同一个幂等键重试（CLAIM_RETRIES 次，退避带抖动），
// 这是接口规范要求客户端做的；重试后领到的仍然只算一张。429 不重试，按原因码计数。
import exec from 'k6/execution';
import { sleep } from 'k6';
import { arrival, bindRun, cfg, claim, setupRun } from './lib/config.js';
import * as api from './lib/api.js';
import * as m from './lib/metrics.js';

if (!claim.batchId) throw new Error('BATCH_ID 必填，例如 BATCH_ID=9');

export const options = m.baseOptions(
  {
    claim:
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
  {
    // 让这几个带标签的子指标出现在汇总里（占位，永远通过）。
    'http_req_duration{name:claimCoupon}': ['p(99)>=0'],
  },
  {
    // 领到的那一次请求 p99 < 200ms（暂定，和下单受理的阈值一样；8b 压测之后按实测重定）。
    lt_claim_ok_ms: ['p(99)<200'],
    http_req_failed: ['rate<0.001'],
  },
);

export function setup() {
  return setupRun('claim');
}

export default function (data) {
  bindRun(data);
  let i = exec.scenario.iterationInTest;
  if (i > 0 && claim.dupRatio > 0 && Math.random() < claim.dupRatio) i -= 1;
  const user = cfg.userBase + (i % cfg.userCount);
  const key = api.nextKey();
  m.claimUsers.add(1);
  for (let attempt = 0; ; attempt++) {
    const res = api.claimCoupon(user, claim.batchId, key);
    if (res.status === 200) {
      m.claimed.add(1);
      m.claimOkMs.add(res.timings.duration);
      return;
    }
    // 409、429 和意外的 4xx：结果确定了（或者不该重试），已经按原因码记过。
    if (res.status !== 0 && res.status < 500) return;
    if (attempt >= claim.retries) {
      m.claimGaveUp.add(1);
      return;
    }
    m.claimRetries.add(1);
    // 退避：基数每次翻倍，取 [一半, 全部] 之间的随机值。
    const base = claim.retryBaseMs * 2 ** attempt;
    sleep((base / 2 + (Math.random() * base) / 2) / 1000);
  }
}

export function handleSummary(data) {
  return m.makeSummary(data, 'claim', {
    lines: (d) => {
      const L = [];
      const c = (k) => m.cnt(d, k);
      const dropped = c('dropped_iterations');
      const secs = d.state && d.state.testRunDurationMs ? d.state.testRunDurationMs / 1000 : 0;
      L.push(`== k6 场景 claim  批次 ${claim.batchId}  时长 ${secs.toFixed(1)}s ==`);
      L.push(
        `迭代数 ${c('iterations')}，因虚拟用户不够未发出的迭代 dropped_iterations=${dropped}` +
          `${dropped > 0 ? '  [!] 实际速率低于目标，结果不可当作目标速率下的结果' : ''}`,
      );
      const reqs = m.vals(d, 'http_reqs');
      const failed = m.vals(d, 'http_req_failed');
      if (reqs) {
        L.push(
          `http 请求 ${reqs.count}（${reqs.rate.toFixed(1)}/s），失败比例 ` +
            `${failed && failed.rate !== undefined ? (100 * failed.rate).toFixed(3) : '-'}%（5xx、超时、连接错误及意外的 4xx；409/429 不算）`,
        );
      }
      L.push(`领券请求（全部结果）http_req_duration{claimCoupon}: ${m.trendLine(d, 'http_req_duration{name:claimCoupon}')}`);
      L.push(`领到的请求 lt_claim_ok_ms: ${m.trendLine(d, 'lt_claim_ok_ms')}`);
      L.push(
        `抢券: 人次 ${c('lt_claim_users')}  领到 ${c('lt_claimed')}  ` +
          `领完了(COUPON_SOLD_OUT) ${c('lt_reason{reason:COUPON_SOLD_OUT}')}  ` +
          `到上限(COUPON_CLAIM_LIMIT_REACHED) ${c('lt_reason{reason:COUPON_CLAIM_LIMIT_REACHED}')}  ` +
          `重试 ${c('lt_claim_retries')}  重试用完没有结果 ${c('lt_claim_gave_up')}`,
      );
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
