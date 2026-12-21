// 攻击场景“刷单”：少数账号在短时间里连着下单、不支付。
//
// 模拟的行为：一小撮账号（ATTACKERS 个，默认 20），每个账号用一台固定的设备（X-Device-Id: atk-order-<账号序号>），
// 以 RATE（默认 20）次/秒的速率轮流下单，只下单，不轮询、不支付、不取消；订单最后超时关掉。
// 被风控拦（403）之后不重试，换下一个请求；5xx 也不重试。
//
// 参数（环境变量）：
//   ATTACKERS         攻击账号数，默认 20，不超过 10 万。账号是 ATTACK_USER_BASE + [0, ATTACKERS)。
//   ATTACK_USER_BASE  攻击号段的起点，默认 9000000000。本脚本只用号段的前 10 万个号（见 README 的号段划分）。
//   RATE、DURATION    到达速率（每秒下几单）和时长；给了 STAGES 就按阶梯走（同 order.js）。
//   SKUS              下单的 SKU，逗号分隔，轮流用，默认 1001,1002（库存要够，每单 1 件）。
//   MAX_VUS、BASE_URL、HOST_HEADER、RUN_ID、REQ_TIMEOUT：同其他场景。
//
// 该被哪类规则拦：请求喂的计数（每个账号每分钟的下单数）；事件喂的计数（24 小时里关掉的订单数，要运行一阵之后才起作用）。
//
// 结果计数（lt_attack{op:createOrder,outcome}）：pass（202）、rejected（RISK_REJECTED）、verify（RISK_VERIFY_REQUIRED）、
// unavailable（RISK_UNAVAILABLE）、rate_limited（429）、other_error。403 和 RISK_UNAVAILABLE 的 503 是预期结果，不算 http_req_failed。
// 本机 gateway 默认按用户和按地址限流，429 会先于风控出现：见 README。
//
// 跑完之后算拦截率：
//   risk replay -attack-users 9000000000-9000099999 ...   （本脚本的号段是 ATTACK_USER_BASE 起的前 10 万个号，包含两端）
// 被受理的订单一行一条记在 orders.jsonl（和 order.js 一样）。
import exec from 'k6/execution';
import { arrival, attack, attackUser, bindRun, cfg, setupRun } from './lib/config.js';
import * as api from './lib/api.js';
import * as m from './lib/metrics.js';

if (attack.attackers > attack.segments.order.count) throw new Error('ATTACKERS 不能超过 10 万（order 的号段长度）');

export const options = m.baseOptions({ attack_order: arrival({}) }, m.attackThresholds(), m.attackThresholds());

export function setup() {
  return setupRun('attack-order');
}

export default function (data) {
  bindRun(data);
  const i = exec.scenario.iterationInTest;
  const n = i % attack.attackers;
  const user = attackUser('order', n);
  const sku = cfg.skus[i % cfg.skus.length];
  const { res } = api.placeOrder(user, sku, 1, undefined, undefined, undefined, { device: `atk-order-${n}`, risk: true });
  api.recordAttack('createOrder', res);
}

export function handleSummary(data) {
  return m.attackSummary(data, 'attack-order', `刷单 账号 ${attack.attackers}`, ['createOrder']);
}
