package service

import (
	"testing"

	"github.com/palemoky/oppenheimer/pkg/testmesh"
)

// 访问库的时限必须比调用方的边车到 orderindex 的每一条路由的超时短：库挂住时要在边车截断之前自己答出降级错误，
// 被截断的请求算 orderindex 的 5xx，连续 5 次就被摘除（ADR-0047）。
func TestDBTimeoutIsShorterThanRoutes(t *testing.T) {
	for route, got := range testmesh.RouteTimeouts(t, "deploy/cluster/mesh/orderindex.yaml") {
		if dbTimeout >= got {
			t.Errorf("route %s: timeout %s is not longer than the database time limit %s; the sidecar would cut the request first", route, got, dbTimeout)
		}
	}
}
