package service

import (
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/testmesh"
)

// 访问库的时限必须比调用方的边车给这条调用的路由超时短：库挂住时 inventory 要在边车截断之前自己答出降级错误，
// 被截断的请求算 inventory 的 5xx，连续 5 次就被摘除（ADR-0047）。
// 哪个接口走哪条路由：GetStock 只有 gateway 调；order 的 Reserve 单独一条；order 的其余调用（WarmUp）一条。
func TestDBTimeoutsAreShorterThanRoutes(t *testing.T) {
	routes := testmesh.RouteTimeouts(t, "deploy/cluster/mesh/inventory.yaml")
	for route, limit := range map[string]time.Duration{
		"from-gateway":       dbTimeout,     // GetStock
		"from-order-reserve": dbTimeout,     // Reserve
		"from-order":         dbTimeoutFast, // WarmUp
	} {
		got, ok := routes[route]
		switch {
		case !ok:
			t.Errorf("route %s not found in the mesh config (have %v)", route, routes)
		case limit >= got:
			t.Errorf("route %s: timeout %s is not longer than the database time limit %s; the sidecar would cut the request first", route, got, limit)
		}
	}
}
