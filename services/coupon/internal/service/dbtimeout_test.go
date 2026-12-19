package service

import (
	"testing"

	"github.com/palemoky/oppenheimer/pkg/testmesh"
)

// 访问库的时限必须比调用方的边车到 coupon 的每一条路由的超时短：库挂住时要在边车截断之前自己答出降级错误，
// 被截断的请求算 coupon 的 5xx，连续 5 次就被摘除（ADR-0047）。gateway 和 order 的路由都在这个文件里。
func TestDBTimeoutIsShorterThanRoutes(t *testing.T) {
	routes := testmesh.RouteTimeouts(t, "deploy/cluster/mesh/coupon.yaml")
	if len(routes) == 0 {
		t.Fatal("deploy/cluster/mesh/coupon.yaml has no routes")
	}
	for route, got := range routes {
		if dbTimeout >= got {
			t.Errorf("route %s: timeout %s is not longer than the database time limit %s; the sidecar would cut the request first", route, got, dbTimeout)
		}
	}
}
