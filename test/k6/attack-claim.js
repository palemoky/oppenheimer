// 攻击场景“薅券”：很多账号、很少的设备，每个账号领一张。
//
// 模拟的行为：每次迭代是一个新账号（ATTACK_USER_BASE + 10 万 + 迭代序号），设备号只有 DEVICES 个
// （默认 5，X-Device-Id: atk-claim-<序号 mod DEVICES>），每个账号对批次 BATCH_ID 领一张。
// 每次用新的幂等键；被风控拦（403）之后不重试，5xx、超时也不重试。
//
// 参数（环境变量）：
//   BATCH_ID          必填，领的批次（批次的总量和每人限领要够；每人限领是 1 以上都可以，账号每个只来一次）。
//   DEVICES           设备号个数，默认 5。
//   ATTACK_USER_BASE  攻击号段的起点，默认 9000000000。本脚本用号段的 [10 万, 90 万) 这 80 万个号。
//   RATE、DURATION    到达速率和时长；RAMP（默认 5s）是速率从 0 升到 RATE 的时间；给了 STAGES 就按阶梯走。
//   MAX_VUS、BASE_URL、HOST_HEADER、RUN_ID、REQ_TIMEOUT：同其他场景。
// 迭代数超过 80 万时账号转回头重领，会得到 COUPON_CLAIM_LIMIT_REACHED（409，记为 other_error），所以
// RATE x 时长不要超过 80 万。
//
// 该被哪类规则拦：设备上不同账号的个数（同一台设备上冒出很多个账号）。
//
// 结果计数（lt_attack{op:claimCoupon,outcome}）：pass（200）、rejected、verify、unavailable（RISK_UNAVAILABLE，503）、
// rate_limited（429）、other_error（领完了、到上限等 409 也在这里，原因码另见 lt_reason）。403 和 RISK_UNAVAILABLE 的 503 不算 http_req_failed。
// 本机 gateway 默认按用户和按地址限流，429 会先于风控出现，且领券要关掉按地址限流：见 README。
//
// 跑完之后算拦截率：risk replay -attack-users 9000100000-9000899999，本脚本的号段是 ATTACK_USER_BASE+100000 到 ATTACK_USER_BASE+899999
// （默认 9000100000-9000899999，包含两端）。
import exec from 'k6/execution';
import { arrival, attack, attackUser, bindRun, cfg, claim, setupRun } from './lib/config.js';
import * as api from './lib/api.js';
import * as m from './lib/metrics.js';

if (!claim.batchId) throw new Error('BATCH_ID 必填，例如 BATCH_ID=9');

export const options = m.baseOptions(
  {
    attack_claim:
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
  m.attackThresholds(),
  m.attackThresholds(),
);

export function setup() {
  return setupRun('attack-claim');
}

export default function (data) {
  bindRun(data);
  const i = exec.scenario.iterationInTest;
  const user = attackUser('claim', i);
  const res = api.claimCoupon(user, claim.batchId, api.nextKey(), { device: `atk-claim-${i % attack.devices}`, risk: true });
  api.recordAttack('claimCoupon', res);
}

export function handleSummary(data) {
  return m.attackSummary(data, 'attack-claim', `薅券 批次 ${claim.batchId} 设备 ${attack.devices}`, ['claimCoupon']);
}
