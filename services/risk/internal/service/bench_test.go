package service

import (
	"os"
	"testing"

	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/testredis"
	"github.com/palemoky/oppenheimer/services/risk/internal/engine"
	"github.com/palemoky/oppenheimer/services/risk/internal/window"
)

// BenchmarkDecide 量一次决策在风控进程里的用时：默认的规则集（rules/default.json），计数走真的 Redis。
// 名单是假的（都不在）、不留痕：名单四个键都不在时是几十纳秒（internal/list 的基准），留痕不在决策的路径上。
// 这个数加上网格的一跳就是 gateway 看到的延迟；设计文档 9a 的预算是 P99 20 毫秒。
//
// 三个场景分开量：它们动的计数个数不一样，而用时几乎全在那一次 Redis 往返上。
func BenchmarkDecide(b *testing.B) {
	content, err := os.ReadFile("../../rules/default.json")
	if err != nil {
		b.Fatal(err)
	}
	src, err := engine.Parse(content)
	if err != nil {
		b.Fatal(err)
	}
	set, err := engine.Compile(1, src)
	if err != nil {
		b.Fatal(err)
	}
	rdb, prefix := testredis.New(b)
	f := newFixture(b, func(d *Deps) {
		d.Counters = window.New(rdb, prefix)
		d.Trail = nil
	})
	f.rules.cur.Store(set)

	for _, scene := range []riskv1.Scene{riskv1.Scene_SCENE_ORDER_SUBMIT, riskv1.Scene_SCENE_COUPON_CLAIM, riskv1.Scene_SCENE_PAY} {
		b.Run(scene.String(), func(b *testing.B) {
			var user int64
			for b.Loop() {
				// 每次换一个用户：同一个用户打几十次就撞上频控的阈值了，量到的会是被拒绝的路径。
				user++
				_, err := f.svc.Decide(b.Context(), &riskv1.DecideRequest{
					Scene: scene, UserId: user, DeviceId: "bench-device", ClientIp: "10.0.0.1", AddressKey: "31.2304,121.4737",
					ItemQuantity: 2, BatchId: 7,
				})
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
