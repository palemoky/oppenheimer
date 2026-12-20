package e2e

import (
	"context"
	"encoding/json/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// 券到期（设计文档 8b（三），ADR-0069）：到期之后“我的券”里是 expired，带它下的单失败；
// 过期任务把状态落库前后，这两个答案一样。到期提醒要把时钟拨到到期前一天，这里做不了，在 coupon 的测试里。
func TestCouponExpires(t *testing.T) {
	t.Parallel()
	sku, user := newSKU(t, 10), newUser()

	// 一个几秒之后就到期的模板。
	until := time.Now().Add(6 * time.Second)
	coupon := claimFrom(t, user, func() (string, error) {
		tpl, err := couponAdmin("template_id", "template", "-title", "e2e 马上到期", "-kind", "fixed", "-face", strconv.Itoa(couponFace),
			"-valid-from", time.Now().Add(-time.Minute).UTC().Format(time.RFC3339), "-valid-until", until.UTC().Format(time.RFC3339Nano))
		if err != nil {
			return "", err
		}
		return couponAdmin("batch_id", "batch", "-template", tpl, "-total", "10", "-per-user", "1")
	})

	time.Sleep(time.Until(until) + 500*time.Millisecond)
	check := func(when string) {
		t.Helper()
		if c := getCoupon(t, user, coupon); c.Status != "expired" || c.OrderID != "" {
			t.Fatalf("%s: coupon = %+v, want expired", when, c)
		}
		id, err := submitWithCoupon(t, user, sku, 2, coupon)
		if err != nil {
			t.Fatal(err)
		}
		wantFailedByCoupon(t, user, id, "COUPON_EXPIRED")
		wantStock(t, sku, stock{Available: 10, Reserved: 0, Sold: 0})
	}
	check("before the expiry job")

	// 手工跑一轮过期任务。服务里的循环可能正在做（同一把互斥锁），那就再试；它也可能已经把这张收走了，
	// 所以不核对张数，只要求命令成功、打出 {"expired": N}。
	eventually(t, 30*time.Second, "coupon expire to run", func() bool {
		cmd := exec.CommandContext(context.Background(), os.Getenv(couponBinEnv), "expire")
		cmd.Env = append(os.Environ(), "MYSQL_DSN="+os.Getenv(couponDSNEnv))
		out, err := cmd.Output()
		if err != nil {
			return false
		}
		var res map[string]int64
		if err := json.Unmarshal(out, &res); err != nil {
			t.Fatalf("coupon expire printed %q", out)
		}
		if _, ok := res["expired"]; !ok {
			t.Fatalf("coupon expire printed %q, want {\"expired\": N}", strings.TrimSpace(string(out)))
		}
		return true
	})
	check("after the expiry job")
}
