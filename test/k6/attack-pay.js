// 攻击场景“支付试探”：少数账号不停地下单、再对订单发起注定失败的支付。
//
// 模拟的行为：ATTACKERS 个账号（默认 20，ATTACK_USER_BASE + 90 万起），每个账号一台固定设备
// （X-Device-Id: atk-pay-<序号>）。每次迭代由下一个账号：下一单（SKU 轮流）、轮询到落库、然后对这笔订单连发
// PAYS_PER_ORDER 次（默认 3）支付，请求体带 {"outcome":"failure"}（gateway.yaml 的 PayOrderRequest.outcome，
// “指定模拟支付的结果，仅用于测试”），让支付渠道模拟失败。
// 被风控拦（403）之后不重试：这笔订单剩下的支付不再发，转到下一次迭代。5xx 也不重试。
//
// 注意：一笔订单只有一张支付单（payment 服务按订单号唯一）。对同一笔订单再次发起支付拿到的是已有的那张支付单，不会
// 产生第二次失败。所以“失败的支付单数”要靠多笔订单攒（每次迭代一笔新订单）；同一笔订单上的重复支付只喂请求数的计数。
// 这和“先各下一单、再反复支付”的字面说法不一样，原因见这一段。
//
// 参数（环境变量）：
//   ATTACKERS         攻击账号数，默认 20，不超过 10 万。
//   PAYS_PER_ORDER    每笔订单发几次支付，默认 3。
//   SKUS              下单的 SKU，轮流用，默认 1001,1002（库存要够）。
//   ATTACK_USER_BASE  攻击号段的起点，默认 9000000000。本脚本用号段的最后 10 万个号 [90 万, 100 万)。
//   RATE、DURATION    到达速率（每秒几次迭代，即几笔订单）和时长；给了 STAGES 就按阶梯走。迭代里有轮询，
//                     所需虚拟用户数约为 速率 x 落库耗时，MAX_VUS 不够时看 dropped_iterations。
//   POLL_INTERVAL_MS、POLL_TIMEOUT_MS 等：同 order.js 的轮询。
//
// 该被哪类规则拦：事件喂的计数（10 分钟里失败的支付单数）；请求喂的计数（支付请求数）也可能先拦。
//
// 结果计数（lt_attack{op,outcome}，op 是 createOrder 或 payOrder）：pass、rejected、verify、unavailable、rate_limited、other_error。
// 支付接口在风控不可用时照常受理（接口规范），所以 payOrder 不会出现 unavailable。403 不算 http_req_failed。
//
// 跑完之后算拦截率：risk replay -attack-users 9000900000-9000999999，本脚本的号段是 ATTACK_USER_BASE+900000 到 ATTACK_USER_BASE+999999
// （默认 9000900000-9000999999，包含两端）。
import exec from 'k6/execution';
import { arrival, attack, attackUser, bindRun, cfg, setupRun } from './lib/config.js';
import * as api from './lib/api.js';
import * as m from './lib/metrics.js';

if (attack.attackers > attack.segments.pay.count) throw new Error('ATTACKERS 不能超过 10 万（pay 的号段长度）');

export const options = m.baseOptions({ attack_pay: arrival({}) }, m.attackThresholds(), m.attackThresholds());

export function setup() {
  return setupRun('attack-pay');
}

export default function (data) {
  bindRun(data);
  const i = exec.scenario.iterationInTest;
  const n = i % attack.attackers;
  const user = attackUser('pay', n);
  const extra = { device: `atk-pay-${n}`, risk: true };
  const sku = cfg.skus[i % cfg.skus.length];
  const placed = api.placeOrder(user, sku, 1, undefined, undefined, undefined, extra);
  api.recordAttack('createOrder', placed.res);
  if (!placed.orderId) return; // 被拦、被限流或出错：换下一次迭代，不重试
  if (api.pollLanded(user, placed.orderId, placed.acceptedAtMs) !== 'pending_payment') return;
  for (let k = 0; k < attack.pays; k++) {
    const res = api.payOrderWith(user, placed.orderId, 'failure', undefined, extra);
    const outcome = api.recordAttack('payOrder', res);
    if (outcome !== 'pass') return; // 被拦或出错：不再发
  }
}

export function handleSummary(data) {
  return m.attackSummary(data, 'attack-pay', `支付试探 账号 ${attack.attackers}`, ['createOrder', 'payOrder']);
}
