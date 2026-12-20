// 场景“附近的门店”：纯读压测，两种请求按比例混合。
//   GET /api/v1/stores/nearby                  （默认 80%）半径按 RADIUS_MIX 取 500、3000、10000 米
//   GET /api/v1/stores/{store_id}/deliverable  （DELIVERABLE_RATIO，默认 20%）
//
// 查询点：从数据文件的门店里随机取一家，坐标加最多 JITTER_M 米的抖动，所以商圈和郊区按门店密度自然分布。
// deliverable 查的就是取到的那家门店，点是抖动后的坐标（抖动在配送范围内外都可能，deliverable=false 是正常结果）。
// 开环：RATE 个迭代/秒；给了 STAGES 走阶梯。每个请求带 X-User-Id 和按用户号算出的 X-Forwarded-For（见 README 的限流一节）。
// 脚本不写文件、虚拟用户之间不共享状态。数据文件同 rider 场景：location-seed -k6-out 的输出，这里只用 stores。
import { SharedArray } from 'k6/data';
import { arrival, bindRun, cfg, nearby as nc, setupRun } from './lib/config.js';
import * as api from './lib/api.js';
import * as m from './lib/metrics.js';
import { uniformUser } from './lib/pick.js';

cfg.spoofAddr = true;

// [id, merchant, lat, lng]；SharedArray 让所有虚拟用户共用一份，按下标取一行时才解析那一行。
const stores = new SharedArray('stores', () => JSON.parse(open(nc.dataFile)).stores);
if (stores.length === 0) {
  throw new Error('数据文件里没有门店（用 location-seed -k6-out 生成，见 README）');
}

// 半径档：标签值是 "<半径>m"，只有 RADIUS_MIX 里列出的几档。
const mix = nc.radiusMix.map((x) => ({ radius: x.radius, tag: `${x.radius}m`, weight: x.weight }));
const mixTotal = mix.reduce((a, x) => a + x.weight, 0);
const tagsOf = {};
for (const x of mix) tagsOf[x.tag] = { radius: x.tag }; // 预先建好，热路径不分配

function pickRadius() {
  let r = Math.random() * mixTotal;
  for (const x of mix) {
    r -= x.weight;
    if (r < 0) return x;
  }
  return mix[mix.length - 1];
}

// 在 (lat, lng) 周围 jitterM 米的圆盘里均匀取一点。
function jitter(lat, lng) {
  const dist = nc.jitterM * Math.sqrt(Math.random());
  const ang = Math.random() * 2 * Math.PI;
  return {
    lat: lat + (dist * Math.cos(ang)) / 111320,
    lng: lng + (dist * Math.sin(ang)) / (111320 * Math.cos((lat * Math.PI) / 180)),
  };
}

// 占位阈值：让带标签的子指标出现在汇总里；真正的阈值只有 http_req_failed。
const extra = {
  'http_req_duration{name:listNearbyStores}': ['p(99)>=0'],
  'http_req_duration{name:checkDelivery}': ['p(99)>=0'],
};
for (const x of mix) extra[`http_req_duration{name:listNearbyStores,radius:${x.tag}}`] = ['p(99)>=0'];

export const options = m.baseOptions({ nearby: arrival() }, extra, { http_req_failed: ['rate<0.01'] });

export function setup() {
  return setupRun('nearby');
}

export default function (data) {
  bindRun(data);
  const user = uniformUser();
  const s = stores[Math.floor(Math.random() * stores.length)]; // 取一次，解析一行
  const p = jitter(s[2], s[3]);
  if (Math.random() < nc.deliverableRatio) {
    const { res, deliverable } = api.checkDelivery(user, s[0], p.lat, p.lng);
    if (res.status === 200 && deliverable !== null) m.deliverableYes.add(deliverable);
    return;
  }
  const x = pickRadius();
  const { res, count } = api.listNearbyStores(user, p.lat, p.lng, x.radius, nc.limit, tagsOf[x.tag]);
  if (res.status === 200 && count >= 0) {
    m.nearbyEmpty.add(count === 0);
    m.nearbyCount.add(count);
  }
}

export function handleSummary(data) {
  return m.makeSummary(data, 'nearby', {
    lines(data) {
      const L = [];
      const secs = data.state && data.state.testRunDurationMs ? data.state.testRunDurationMs / 1000 : 0;
      const stageNote = cfg.stages.length > 0 ? `阶梯 ${cfg.stages.map((x) => `${x.target}:${x.duration}`).join(',')}` : `目标 ${cfg.rate}/s`;
      L.push(`== k6 场景 nearby  时长 ${secs.toFixed(1)}s  ${stageNote}  deliverable 占 ${(100 * nc.deliverableRatio).toFixed(0)}%  抖动 ${nc.jitterM}m ==`);
      const dropped = m.cnt(data, 'dropped_iterations');
      L.push(`迭代数 ${m.cnt(data, 'iterations')}，dropped_iterations=${dropped}${dropped > 0 ? '  [!] 实际速率低于目标，结果不可当作目标速率下的结果' : ''}`);
      const vu = m.vals(data, 'vus_max');
      if (vu) L.push(`vus_max=${vu.value !== undefined ? vu.value : vu.max}`);
      const reqs = m.vals(data, 'http_reqs');
      const failed = m.vals(data, 'http_req_failed');
      if (reqs) L.push(`http 请求 ${reqs.count}（${reqs.rate.toFixed(1)}/s），失败比例 ${failed ? (100 * failed.rate).toFixed(3) : '-'}%（5xx、超时、连接错误及意外的 4xx；409/429 不算）`);
      L.push(`附近的门店 listNearbyStores（${m.cnt(data, 'http_reqs{name:listNearbyStores}')} 次）: ${m.trendLine(data, 'http_req_duration{name:listNearbyStores}')}`);
      for (const x of mix) {
        const key = `http_req_duration{name:listNearbyStores,radius:${x.tag}}`;
        L.push(`  半径 ${x.tag}（${m.cnt(data, key)} 次）: ${m.trendLine(data, key)}`);
      }
      const empty = m.vals(data, 'lt_nearby_empty');
      const cntv = m.vals(data, 'lt_nearby_count');
      L.push(
        `返回门店数为 0 的比例 ${empty ? (100 * empty.rate).toFixed(1) : '-'}%  返回门店数 avg=${cntv ? cntv.avg.toFixed(1) : '-'} max=${cntv ? cntv.max : '-'}（limit=${nc.limit}）`,
      );
      L.push(`配送范围 checkDelivery（${m.cnt(data, 'http_reqs{name:checkDelivery}')} 次）: ${m.trendLine(data, 'http_req_duration{name:checkDelivery}')}`);
      const yes = m.vals(data, 'lt_deliverable_yes');
      L.push(`deliverable=true 的比例 ${yes ? (100 * yes.rate).toFixed(1) : '-'}%（取决于抖动距离和配送范围，不是对错指标）`);
      const rs = [];
      for (const r of m.REASONS) {
        const c = m.cnt(data, `lt_reason{reason:${r}}`);
        if (c > 0) rs.push(`${r}=${c}`);
      }
      L.push(`原因码计数: ${rs.length > 0 ? rs.join(' ') : '无'}`);
      for (const r of ['RATE_LIMITED', 'OTHER']) {
        const by = [];
        for (const o of ['listNearbyStores', 'checkDelivery']) {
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
