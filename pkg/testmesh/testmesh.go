// Package testmesh 给测试读 deploy/cluster/mesh/ 里路由的超时，用来核对“进程里的时限比调用方边车的路由超时短”
// 这一类约定（ADR-0043、ADR-0047）：两个数写在两个地方，改了一处忘了另一处时要有测试拦住。
package testmesh

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"
)

var (
	routeName    = regexp.MustCompile(`^\s*-\s*name:\s*(\S+)\s*(?:#.*)?$`)
	routeTimeout = regexp.MustCompile(`^\s*timeout:\s*([0-9.]+(?:ms|s))\s*(?:#.*)?$`)
)

// RouteTimeouts 读仓库里的一份 Istio 清单（rel 是相对仓库根目录的路径），返回其中 VirtualService 的每条
// 带名字的路由的超时：路由名 → 超时。不解析 YAML 的结构，只认“- name: X”后面第一个“timeout: Y”；
// 一条都没有读到时测试失败（多半是文件的写法变了）。
func RouteTimeouts(t testing.TB, rel string) map[string]time.Duration {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(repoRoot(t), filepath.FromSlash(rel)))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]time.Duration{}
	name := ""
	for _, line := range regexp.MustCompile(`\r?\n`).Split(string(data), -1) {
		if m := routeName.FindStringSubmatch(line); m != nil {
			name = m[1]
			continue
		}
		m := routeTimeout.FindStringSubmatch(line)
		if m == nil || name == "" {
			continue
		}
		d, err := time.ParseDuration(m[1])
		if err != nil {
			t.Fatalf("%s: route %s: timeout %q: %v", rel, name, m[1], err)
		}
		if _, dup := out[name]; !dup {
			out[name] = d
		}
		name = ""
	}
	if len(out) == 0 {
		t.Fatalf("%s: no named route with a timeout found; did the format change?", rel)
	}
	return out
}

// repoRoot 从当前目录往上找到有 go.work 的那一层。
func repoRoot(t testing.TB) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.work")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("go.work not found above the working directory")
		}
		dir = parent
	}
}
