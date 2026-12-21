package e2e

// 风控的端到端用例（设计文档 9a、ADR-0074 到 0076）：gateway 在下单、领券、支付之前问风控，
// 规则集和名单改了之后不重启就生效，拒绝的决定落进留痕，风控不响应时按场景的预案放行或拒绝。
//
// 依赖：E2E_RISK_BIN（risk 可执行文件，用它的 rules、list 子命令）、E2E_RISK_DSN（风控的库），由 scripts/e2e.sh 设；
// 没有设时（集群上的 e2e，风控还没有部署）这些用例跳过。暂停风控的用例另外要 E2E_RISK_PID（scripts/run-local.sh 设）。
//
// 隔离：这些用例发布的规则集对整个 gateway 生效，所以它们都不调用 t.Parallel()。go test 先依次跑完不并行的顶层用例，
// 才放开并行的那些，所以发布规则集的时候没有别的用例在跑。即便如此，每条测试规则的条件都只认这个用例自己的
// 用户号或设备号，结束时（t.Cleanup）再发布一次基线（testdata/risk_baseline.json）：恢复得慢一点也碰不到别人。

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/pkg/mysqlx"
)

const (
	riskBinEnv = "E2E_RISK_BIN"
	riskDSNEnv = "E2E_RISK_DSN"
	riskPIDEnv = "E2E_RISK_PID"

	riskBaselineFile = "testdata/risk_baseline.json"

	// 风控的决定（riskv1.Decision），留痕表 decision 列里的值。
	riskDecisionReject = 3

	// riskPoll 是等规则生效时两次请求的间隔。按用户加接口的限流是下单每秒 5 个、桶容量 10，
	// 每 300 毫秒一个请求可以一直问下去不被限住。
	riskPoll = 300 * time.Millisecond
)

// riskRule 是规则集里的一条规则，字段见 services/risk/internal/engine 的 RuleSource。
type riskRule struct {
	ID     string `json:"id"`
	Scene  string `json:"scene"`
	Expr   string `json:"expr"`
	Action string `json:"action"`
	Reason string `json:"reason"`
	Mode   string `json:"mode"`
}

type riskSet struct {
	Counters []map[string]any `json:"counters"`
	Rules    []riskRule       `json:"rules"`
}

func requireRisk(t *testing.T) {
	t.Helper()
	if os.Getenv(riskBinEnv) == "" || os.Getenv(riskDSNEnv) == "" {
		t.Skipf("%s and %s are required; run via `make e2e`", riskBinEnv, riskDSNEnv)
	}
}

// riskAdmin 运行 risk 的管理子命令，返回它打印的那一行 JSON。
func riskAdmin(t testing.TB, args ...string) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Getenv(riskBinEnv), args...)
	cmd.Env = append(os.Environ(), "MYSQL_DSN="+os.Getenv(riskDSNEnv))
	out, err := cmd.Output()
	if err != nil {
		var stderr []byte
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			stderr = ee.Stderr
		}
		t.Fatalf("risk %v: %v: %s", args, err, stderr)
	}
	var res map[string]any
	if err := json.Unmarshal(out, &res); err != nil {
		t.Fatalf("risk %v printed %q: %v", args, out, err)
	}
	return res
}

// riskVersion 取 publish、activate、show 打印的版本号。
func riskVersion(t testing.TB, res map[string]any) int64 {
	t.Helper()
	v, ok := res["version"].(float64)
	if !ok || v <= 0 {
		t.Fatalf("risk printed %v, want a positive version", res)
	}
	return int64(v)
}

func loadRiskBaseline(t testing.TB) riskSet {
	t.Helper()
	b, err := os.ReadFile(riskBaselineFile)
	if err != nil {
		t.Fatal(err)
	}
	var s riskSet
	if err := json.Unmarshal(b, &s); err != nil {
		t.Fatalf("parse %s: %v", riskBaselineFile, err)
	}
	return s
}

// restoreRiskBaseline 在用例结束时把基线发布成新的一个版本。
func restoreRiskBaseline(t *testing.T) {
	t.Cleanup(func() {
		abs, err := filepath.Abs(riskBaselineFile)
		if err != nil {
			t.Error(err)
			return
		}
		riskAdmin(t, "rules", "publish", "-file", abs, "-note", "e2e baseline restored by "+t.Name())
	})
}

// publishRisk 在基线上加几条规则发布，等到 gateway 的行为反映出这个版本才返回版本号。
//
// 怎么知道生效了：同一个版本里另加一条“拒绝探针用户下单”的规则，探针用户是新的、只在这里用，
// 轮询到它下单被拒就说明 risk 换上了这个版本（之前的版本里没有它）。探针只下单，不碰被测用户的计数。
func publishRisk(t *testing.T, sku int64, rules ...riskRule) int64 {
	t.Helper()
	probe := newUser()
	set := loadRiskBaseline(t)
	set.Rules = append(set.Rules, rules...)
	set.Rules = append(set.Rules, riskRule{
		ID: "e2e.probe", Scene: "order_submit", Expr: fmt.Sprintf("req.user_id == %d", probe),
		Action: "reject", Reason: "E2E_PROBE", Mode: "enforce",
	})
	b, err := json.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(file, b, 0o600); err != nil {
		t.Fatal(err)
	}
	v := riskVersion(t, riskAdmin(t, "rules", "publish", "-file", file, "-note", "e2e "+t.Name()))
	waitOrderRejected(t, probe, sku, "probe of rule set version "+strconv.FormatInt(v, 10))
	return v
}

// riskCall 和 call 一样，另外可以带 X-Device-Id。
func riskCall(t testing.TB, method, path string, userID int64, idemKey, device string, body any) response {
	t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, baseURL+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-User-Id", strconv.FormatInt(userID, 10))
	if idemKey != "" {
		req.Header.Set("Idempotency-Key", idemKey)
	}
	if device != "" {
		req.Header.Set("X-Device-Id", device)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	buf, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response{status: resp.StatusCode, header: resp.Header, body: buf}
}

// riskSubmit 下一单，不等落库。
func riskSubmit(t testing.TB, user, sku int64) response {
	t.Helper()
	return mustCall(t, http.MethodPost, "/api/v1/orders", user, newKey(), createOrderBody(sku, 1))
}

// riskClaim 从批次里领一张券。device 为空时不带 X-Device-Id。
func riskClaim(t testing.TB, user int64, batch, device string) response {
	t.Helper()
	return riskCall(t, http.MethodPost, "/api/v1/coupon-batches/"+batch+"/claim", user, newKey(), device, nil)
}

// riskErrorDecision 取 403 的 error.decision_id。
func riskErrorDecision(t testing.TB, r response) string {
	t.Helper()
	var e struct {
		Error struct {
			Code       string `json:"code"`
			DecisionID string `json:"decision_id"`
		} `json:"error"`
	}
	r.decode(t, &e)
	return e.Error.DecisionID
}

// wantRisk 要求响应是 403 加指定的风控错误码和非空的决策号，返回决策号。
func wantRisk(t testing.TB, r response, code string) string {
	t.Helper()
	if r.status != http.StatusForbidden || r.errorCode() != code {
		t.Fatalf("status %d: %s, want 403 %s", r.status, r.body, code)
	}
	id := riskErrorDecision(t, r)
	if id == "" || id == "0" {
		t.Fatalf("%s without a decision_id: %s", code, r.body)
	}
	return id
}

// waitOrderRejected 轮询到这个用户下单被风控拒绝，返回那次的决策号。被限流（429）和受理（202）都接着问。
func waitOrderRejected(t testing.TB, user, sku int64, what string) string {
	t.Helper()
	var id string
	var last response
	deadline := time.Now().Add(15 * time.Second)
	for {
		last = riskSubmit(t, user, sku)
		if last.status == http.StatusForbidden && last.errorCode() == "RISK_REJECTED" {
			id = wantRisk(t, last, "RISK_REJECTED")
			return id
		}
		if last.status != http.StatusAccepted && last.status != http.StatusTooManyRequests {
			t.Fatalf("waiting for %s: status %d: %s", what, last.status, last.body)
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s; last status %d: %s", what, last.status, last.body)
		}
		time.Sleep(riskPoll)
	}
}

// waitOrderAccepted 轮询到这个用户下单被受理（202）。
func waitOrderAccepted(t testing.TB, user, sku int64, timeout time.Duration, what string) {
	t.Helper()
	var last response
	deadline := time.Now().Add(timeout)
	for {
		last = riskSubmit(t, user, sku)
		if last.status == http.StatusAccepted {
			return
		}
		if last.status != http.StatusForbidden && last.status != http.StatusTooManyRequests {
			t.Fatalf("waiting for %s: status %d: %s", what, last.status, last.body)
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s; last status %d: %s", timeout, what, last.status, last.body)
		}
		time.Sleep(riskPoll)
	}
}

func wantAccepted(t testing.TB, r response, what string) {
	t.Helper()
	if r.status != http.StatusAccepted {
		t.Fatalf("%s: status %d: %s, want 202", what, r.status, r.body)
	}
}

// riskBatch 建一个领券用例自己的批次：每人限领 3 张，总量足够。
func riskBatch(t *testing.T) string {
	t.Helper()
	if os.Getenv(couponBinEnv) == "" || os.Getenv(couponDSNEnv) == "" {
		t.Skipf("%s and %s are required; run via `make e2e`", couponBinEnv, couponDSNEnv)
	}
	tpl, err := couponAdmin("template_id", "template", "-title", "e2e risk", "-kind", "threshold",
		"-threshold", strconv.Itoa(couponThreshold), "-face", strconv.Itoa(couponFace), "-valid-days", "1")
	if err != nil {
		t.Fatal(err)
	}
	batch, err := couponAdmin("batch_id", "batch", "-template", tpl, "-total", "1000", "-per-user", "3")
	if err != nil {
		t.Fatal(err)
	}
	return batch
}

func wantClaimed(t testing.TB, r response, what string) {
	t.Helper()
	if r.status != http.StatusOK {
		t.Fatalf("%s: status %d: %s, want 200", what, r.status, r.body)
	}
}

// ---------- 用例 ----------

// a + g：一个用户一分钟内的第 4 单被拒，别的用户不受影响；拒绝的决定按决策号落进留痕表。
func TestRiskOrderBurstRejected(t *testing.T) {
	requireRisk(t)
	restoreRiskBaseline(t)
	sku := newSKU(t, 1000)
	user, other := newUser(), newUser()
	publishRisk(t, sku, riskRule{
		ID: "e2e.order_burst", Scene: "order_submit",
		Expr:   fmt.Sprintf("req.user_id == %d && user.order_cnt_1m > 3", user),
		Action: "reject", Reason: "ORDER_TOO_FREQUENT", Mode: "enforce",
	})

	for i := range 3 {
		wantAccepted(t, riskSubmit(t, user, sku), fmt.Sprintf("submit %d of user %d", i+1, user))
	}
	id := wantRisk(t, riskSubmit(t, user, sku), "RISK_REJECTED")
	for i := range 4 {
		wantAccepted(t, riskSubmit(t, other, sku), fmt.Sprintf("submit %d of the other user %d", i+1, other))
	}

	// 留痕：风控把决定发到 risk.decisions，自己消费、按批落库，所以要等。
	db, err := mysqlx.Open(t.Context(), mysqlx.Config{DSN: os.Getenv(riskDSNEnv), MaxOpenConns: 2})
	if err != nil {
		t.Fatalf("open risk db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	var decision, rowUser int64
	eventually(t, 10*time.Second, "decision "+id+" in the decision table", func() bool {
		err := db.QueryRowContext(t.Context(), "SELECT decision, user_id FROM decision WHERE decision_id = ?", id).Scan(&decision, &rowUser)
		if errors.Is(err, sql.ErrNoRows) {
			return false
		}
		if err != nil {
			t.Fatalf("read decision %s: %v", id, err)
		}
		return true
	})
	if decision != riskDecisionReject || rowUser != user {
		t.Fatalf("decision %s = (decision %d, user %d), want (%d, %d)", id, decision, rowUser, riskDecisionReject, user)
	}
}

// b：同一台设备上第 3 个领券的账号被拒；同一个账号不带设备号就能领到。
func TestRiskCouponDeviceSharedRejected(t *testing.T) {
	requireRisk(t)
	batch := riskBatch(t)
	restoreRiskBaseline(t)
	sku := newSKU(t, 1000)
	device := fmt.Sprintf("e2e-dev-%d", time.Now().UnixNano())
	publishRisk(t, sku, riskRule{
		ID: "e2e.device_users", Scene: "coupon_claim",
		Expr:   fmt.Sprintf("req.device_id == %q && device.claim_user_distinct_1h >= 3", device),
		Action: "reject", Reason: "DEVICE_SHARED", Mode: "enforce",
	})

	u1, u2, u3 := newUser(), newUser(), newUser()
	wantClaimed(t, riskClaim(t, u1, batch, device), "first user on the device")
	wantClaimed(t, riskClaim(t, u2, batch, device), "second user on the device")
	wantRisk(t, riskClaim(t, u3, batch, device), "RISK_REJECTED")
	wantClaimed(t, riskClaim(t, u3, batch, ""), "third user without a device id")
}

// c：支付前要求验证时答 403 RISK_VERIFY_REQUIRED，不建支付单，订单还是待支付。
func TestRiskPayVerifyRequired(t *testing.T) {
	requireRisk(t)
	restoreRiskBaseline(t)
	sku := newSKU(t, 1000)
	user := newUser()
	publishRisk(t, sku, riskRule{
		ID: "e2e.pay_verify", Scene: "pay", Expr: fmt.Sprintf("req.user_id == %d", user),
		Action: "verify", Reason: "PAY_VERIFY", Mode: "enforce",
	})

	o := mustCreateOrder(t, user, sku, 1)
	wantRisk(t, mustCall(t, http.MethodPost, "/api/v1/orders/"+o.OrderID+"/pay", user, "", nil), "RISK_VERIFY_REQUIRED")
	// 超时关单是 E2E_PAYMENT_TIMEOUT（3 秒）之后，这里紧接着查，看到的应当还是待支付。
	if got := getOrder(t, user, o.OrderID); got.Status != "pending_payment" {
		t.Fatalf("order %s after a verify decision is %q, want pending_payment", o.OrderID, got.Status)
	}
	if p, found := getPayment(t, user, o.OrderID); found {
		t.Fatalf("order %s has a payment %+v after a verify decision, want none", o.OrderID, p)
	}
}

// d：拉黑之后几秒内下单被拒（基线里按黑名单拒绝的规则是 enforce），移出之后恢复。
func TestRiskBlacklist(t *testing.T) {
	requireRisk(t)
	sku := newSKU(t, 1000)
	user := newUser()
	value := strconv.FormatInt(user, 10)
	wantAccepted(t, riskSubmit(t, user, sku), "submit before the user is blacklisted")

	riskAdmin(t, "list", "put", "-dim", "user", "-value", value, "-type", "black", "-reason", "e2e")
	t.Cleanup(func() { riskAdmin(t, "list", "remove", "-dim", "user", "-value", value) })
	waitOrderRejected(t, user, sku, "the blacklisted user to be rejected")

	res := riskAdmin(t, "list", "remove", "-dim", "user", "-value", value)
	if res["found"] != true {
		t.Fatalf("list remove printed %v, want found=true", res)
	}
	// 移出走增量同步（约 1 秒）清掉确认缓存；最坏要等确认缓存的 10 秒过期。
	waitOrderAccepted(t, user, sku, 20*time.Second, "the user to be accepted after removal")
}

// e + f：规则集热加载。发布一条拒绝这个用户的规则，看到拒绝；切回原来的版本，看到放行；风控进程一直是同一个。
// 同一条规则是 shadow 时只留痕，请求照常受理。
func TestRiskRuleHotReloadAndShadow(t *testing.T) {
	requireRisk(t)
	restoreRiskBaseline(t)
	sku := newSKU(t, 1000)
	alive := func() {}
	if v := os.Getenv(riskPIDEnv); v != "" {
		pid, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("parse %s: %v", riskPIDEnv, err)
		}
		alive = func() {
			t.Helper()
			if err := syscall.Kill(pid, 0); err != nil {
				t.Fatalf("risk process %d is gone: %v", pid, err)
			}
		}
	}
	alive()
	before := riskVersion(t, riskAdmin(t, "rules", "show"))

	user := newUser()
	wantAccepted(t, riskSubmit(t, user, sku), "submit before the reject rule")
	reject := riskRule{
		ID: "e2e.reject_user", Scene: "order_submit", Expr: fmt.Sprintf("req.user_id == %d", user),
		Action: "reject", Reason: "E2E_REJECT", Mode: "enforce",
	}
	publishRisk(t, sku, reject)
	wantRisk(t, riskSubmit(t, user, sku), "RISK_REJECTED")

	// 回滚：指针挪回发布之前的版本，不发布新内容。
	riskAdmin(t, "rules", "activate", "-version", strconv.FormatInt(before, 10))
	waitOrderAccepted(t, user, sku, 10*time.Second, "the user to be accepted after rolling back to version "+strconv.FormatInt(before, 10))
	alive()

	t.Run("shadow", func(t *testing.T) {
		shadowUser := newUser()
		publishRisk(t, sku, riskRule{
			ID: "e2e.reject_user", Scene: "order_submit", Expr: fmt.Sprintf("req.user_id == %d", shadowUser),
			Action: "reject", Reason: "E2E_REJECT", Mode: "shadow",
		})
		wantAccepted(t, riskSubmit(t, shadowUser, sku), "submit matched only by a shadow rule")
	})
}

// h：风控不响应（进程被暂停）时下单按预案放行、领券按预案答 503 RISK_UNAVAILABLE；恢复之后领券恢复。
//
// 用暂停（SIGSTOP）而不是杀掉再起：e2e 的脚本没有给用例重启服务的办法，暂停的进程恢复之后原样接着跑。
// 对 gateway 来说两者一样：边车 100 毫秒等不到回答就超时，连续 5 次之后把风控摘掉 5 秒。
func TestRiskUnavailableFallsBackByScene(t *testing.T) {
	requireRisk(t)
	v := os.Getenv(riskPIDEnv)
	if v == "" {
		t.Skipf("%s is required to pause risk; run via `make e2e`", riskPIDEnv)
	}
	pid, err := strconv.Atoi(v)
	if err != nil {
		t.Fatalf("parse %s: %v", riskPIDEnv, err)
	}
	batch := riskBatch(t)
	sku := newSKU(t, 1000)
	wantClaimed(t, riskClaim(t, newUser(), batch, ""), "claim before risk is paused")

	if err := syscall.Kill(pid, syscall.SIGSTOP); err != nil {
		t.Fatalf("pause risk %d: %v", pid, err)
	}
	resumed := false
	resume := func() {
		if resumed {
			return
		}
		resumed = true
		if err := syscall.Kill(pid, syscall.SIGCONT); err != nil {
			t.Errorf("resume risk %d: %v", pid, err)
		}
	}
	t.Cleanup(resume)

	// 前几次是等到边车超时，之后是被摘除、立刻失败；两种都要按预案。
	for i := range 8 {
		wantAccepted(t, riskSubmit(t, newUser(), sku), fmt.Sprintf("submit %d while risk is paused", i+1))
		r := riskClaim(t, newUser(), batch, "")
		if r.status != http.StatusServiceUnavailable || r.errorCode() != "RISK_UNAVAILABLE" {
			t.Fatalf("claim %d while risk is paused: status %d: %s, want 503 RISK_UNAVAILABLE", i+1, r.status, r.body)
		}
	}

	resume()
	// 被摘除的 5 秒过去、边车重新连上之后才恢复。每次换一个用户号，不碰每人限领。
	eventually(t, 20*time.Second, "claims to succeed after risk is resumed", func() bool {
		r := riskClaim(t, newUser(), batch, "")
		if r.status == http.StatusOK {
			return true
		}
		if r.status != http.StatusServiceUnavailable {
			t.Fatalf("claim after risk is resumed: status %d: %s", r.status, r.body)
		}
		time.Sleep(200 * time.Millisecond)
		return false
	})
}
