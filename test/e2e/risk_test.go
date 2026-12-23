package e2e

// 风控的端到端用例（设计文档 9a、ADR-0074 到 0076）：gateway 在下单、领券、支付之前问风控，
// 规则集和名单改了之后不重启就生效，拒绝的决定落进留痕，风控不响应时按场景的预案放行或拒绝。
//
// 依赖：E2E_RISK_BIN（risk 可执行文件，用它的 rules、list 子命令）、E2E_RISK_DSN（风控的库），由 scripts/e2e.sh 设；
// 集群上的 e2e 也设（deploy/cluster/e2e/test-job.yaml）；没有设时这些用例跳过。暂停风控的用例另外要 E2E_RISK_PID
// （scripts/run-local.sh 设）：集群上测试进程对别的 Pod 发不了信号，只有它（TestRiskUnavailableFallsBackByScene）跳过。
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

	"github.com/palemoky/oppenheimer/api/eventx"
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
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
	return publishRiskCounters(t, sku, nil, rules...)
}

// publishRiskCounters 和 publishRisk 一样，另外在基线上加几个计数。
//
// 事件喂的计数要先发布、等生效，再造事件：风控的特征消费者按它当时装着的规则集翻译事件，
// 规则集里还没有这个计数时事件被跳过（位点照常提交），之后不会补。
func publishRiskCounters(t *testing.T, sku int64, counters []map[string]any, rules ...riskRule) int64 {
	t.Helper()
	probe := newUser()
	set := loadRiskBaseline(t)
	set.Counters = append(set.Counters, counters...)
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
	return riskCallToken(t, method, path, userID, idemKey, device, "", body)
}

// riskCallToken 和 riskCall 一样，另外可以带 X-Risk-Token。device、token 为空时不带对应的请求头。
func riskCallToken(t testing.TB, method, path string, userID int64, idemKey, device, token string, body any) response {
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
	if token != "" {
		req.Header.Set("X-Risk-Token", token)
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

// openRiskDB 连风控的库（E2E_RISK_DSN），用例结束时关掉。
func openRiskDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := mysqlx.Open(t.Context(), mysqlx.Config{DSN: os.Getenv(riskDSNEnv), MaxOpenConns: 2})
	if err != nil {
		t.Fatalf("open risk db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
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
	db := openRiskDB(t)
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

// ---------- 9b：验证凭证（设计文档 9b 第 4 节、ADR-0078） ----------

// riskVerifyAnswer 是模拟验证的正确答案（风控的 RISK_VERIFY_ANSWER 默认值，scripts/run-local.sh 没有改它）。
const riskVerifyAnswer = "ok"

// riskVerify 调 POST /api/v1/risk/verify。decisionID 为空时不带。
func riskVerify(t testing.TB, user int64, scene, decisionID, answer string) response {
	t.Helper()
	body := map[string]any{"scene": scene, "answer": answer}
	if decisionID != "" {
		body["decision_id"] = decisionID
	}
	return mustCall(t, http.MethodPost, "/api/v1/risk/verify", user, "", body)
}

// mustRiskToken 答对验证，返回凭证。凭证 5 分钟过期，这里核对过期时间落在这个范围里。
func mustRiskToken(t testing.TB, user int64, scene, decisionID string) string {
	t.Helper()
	r := riskVerify(t, user, scene, decisionID, riskVerifyAnswer)
	if r.status != http.StatusOK {
		t.Fatalf("verify %s for user %d: status %d: %s, want 200", scene, user, r.status, r.body)
	}
	var v struct {
		Token      string    `json:"token"`
		ExpireTime time.Time `json:"expire_time"`
	}
	r.decode(t, &v)
	if v.Token == "" {
		t.Fatalf("verify %s for user %d returned no token: %s", scene, user, r.body)
	}
	// 本机的钟和风控的是同一个，留几秒的余量给请求本身。
	if now := time.Now(); v.ExpireTime.Before(now) || v.ExpireTime.After(now.Add(5*time.Minute+5*time.Second)) {
		t.Fatalf("token expires at %v, want within 5 minutes of %v", v.ExpireTime, now)
	}
	return v.Token
}

// riskSubmitToken 带着设备号和凭证下一单，不等落库。
func riskSubmitToken(t testing.TB, user, sku int64, device, token string) response {
	t.Helper()
	return riskCallToken(t, http.MethodPost, "/api/v1/orders", user, newKey(), device, token, createOrderBody(sku, 1))
}

// riskPay 带着凭证发起支付。outcome 为空时不指定模拟的结果。
func riskPay(t testing.TB, user int64, orderID, token, outcome string) response {
	t.Helper()
	var body any
	if outcome != "" {
		body = map[string]any{"outcome": outcome}
	}
	return riskCallToken(t, http.MethodPost, "/api/v1/orders/"+orderID+"/pay", user, "", "", token, body)
}

// waitRiskRecord 轮询留痕表，直到这个用户在这个场景下有一条记录满足 match，返回解开的那条。
// 通过的决策也留痕（队列满时会丢，e2e 的量到不了），落库是异步的。
func waitRiskRecord(t *testing.T, db *sql.DB, user int64, scene riskv1.Scene, what string, match func(*riskv1.DecisionRecord) bool) *riskv1.DecisionRecord {
	t.Helper()
	var rec *riskv1.DecisionRecord
	eventually(t, 10*time.Second, fmt.Sprintf("%s of user %d in scene %v in the decision table", what, user, scene), func() bool {
		rows, err := db.QueryContext(t.Context(), "SELECT record FROM decision WHERE user_id = ? AND scene = ?", user, int32(scene))
		if err != nil {
			t.Fatalf("read decisions of user %d: %v", user, err)
		}
		defer rows.Close()
		for rows.Next() {
			var b []byte
			if err := rows.Scan(&b); err != nil {
				t.Fatalf("scan decision of user %d: %v", user, err)
			}
			r, err := eventx.UnmarshalRiskDecision(b)
			if err != nil {
				t.Fatalf("decision of user %d: %v", user, err)
			}
			if match(r) {
				rec = r
				return true
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("read decisions of user %d: %v", user, err)
		}
		return false
	})
	return rec
}

// riskFeature 取记录里某个特征的整数值；记录里没有它时 ok 为 false。
func riskFeature(rec *riskv1.DecisionRecord, name string) (v int64, ok bool) {
	for _, f := range rec.GetFeatures() {
		if f.GetName() == name {
			return f.GetIntValue(), true
		}
	}
	return 0, false
}

// waitWaivedRecord 等这个用户在这个场景下有一条“凭证免掉了验证”的记录，核对它是通过、没有存凭证。
func waitWaivedRecord(t *testing.T, db *sql.DB, user int64, scene riskv1.Scene) *riskv1.DecisionRecord {
	t.Helper()
	rec := waitRiskRecord(t, db, user, scene, "a verify_waived decision", (*riskv1.DecisionRecord).GetVerifyWaived)
	if rec.GetDecision() != riskv1.Decision_DECISION_PASS {
		t.Fatalf("waived decision %d is %v, want PASS", rec.GetDecisionId(), rec.GetDecision())
	}
	// 凭证是口令，不进留痕。
	if tok := rec.GetRequest().GetVerifyToken(); tok != "" {
		t.Fatalf("waived decision %d stored the verify token %q, want it cleared", rec.GetDecisionId(), tok)
	}
	return rec
}

// 要求验证 → 答错 403 → 答对拿凭证 → 带凭证重发通过，留痕记 verify_waived、不存凭证；
// 凭证一次性、绑定用户和场景；被拒绝的请求不消耗凭证。下单、支付、领券各走一遍。
//
// 一次发布覆盖全部子用例（每个子用例用自己的用户），省掉几次等规则集生效。
// 验证接口按用户限流（每秒 1 次、桶 5），每个用户在这里最多调 3 次。
func TestRiskVerifyToken(t *testing.T) {
	requireRisk(t)
	restoreRiskBaseline(t)
	sku := newSKU(t, 1000)
	orderUser, otherUser, payUser, claimUser, rejectUser := newUser(), newUser(), newUser(), newUser(), newUser()
	badDevice := fmt.Sprintf("e2e-bad-%d", time.Now().UnixNano())
	publishRisk(t, sku,
		riskRule{
			ID: "e2e.verify_order", Scene: "order_submit",
			Expr:   fmt.Sprintf("req.user_id == %d || req.user_id == %d || req.user_id == %d", orderUser, otherUser, rejectUser),
			Action: "verify", Reason: "E2E_VERIFY", Mode: "enforce",
		},
		riskRule{
			ID: "e2e.reject_device", Scene: "order_submit",
			Expr:   fmt.Sprintf("req.user_id == %d && req.device_id == %q", rejectUser, badDevice),
			Action: "reject", Reason: "E2E_REJECT", Mode: "enforce",
		},
		riskRule{
			ID: "e2e.verify_pay", Scene: "pay", Expr: fmt.Sprintf("req.user_id == %d", payUser),
			Action: "verify", Reason: "E2E_VERIFY", Mode: "enforce",
		},
		riskRule{
			ID: "e2e.verify_claim", Scene: "coupon_claim", Expr: fmt.Sprintf("req.user_id == %d", claimUser),
			Action: "verify", Reason: "E2E_VERIFY", Mode: "enforce",
		},
	)
	db := openRiskDB(t)

	t.Run("order", func(t *testing.T) {
		id := wantRisk(t, riskSubmitToken(t, orderUser, sku, "", ""), "RISK_VERIFY_REQUIRED")
		if r := riskVerify(t, orderUser, "order_submit", id, "wrong"); r.status != http.StatusForbidden || r.errorCode() != "RISK_VERIFY_FAILED" {
			t.Fatalf("wrong answer: status %d: %s, want 403 RISK_VERIFY_FAILED", r.status, r.body)
		}
		token := mustRiskToken(t, orderUser, "order_submit", id)
		wantAccepted(t, riskSubmitToken(t, orderUser, sku, "", token), "submit with the token")
		waitWaivedRecord(t, db, orderUser, riskv1.Scene_SCENE_ORDER_SUBMIT)

		// 一次性：同一个凭证再用，照旧要求验证。
		wantRisk(t, riskSubmitToken(t, orderUser, sku, "", token), "RISK_VERIFY_REQUIRED")

		// 绑定用户：别人（也被要求验证）拿这个用户的新凭证不认；被拒的这次不消耗它，本人随后还能用。
		fresh := mustRiskToken(t, orderUser, "order_submit", "")
		wantRisk(t, riskSubmitToken(t, otherUser, sku, "", fresh), "RISK_VERIFY_REQUIRED")
		wantAccepted(t, riskSubmitToken(t, orderUser, sku, "", fresh), "submit with a token another user tried")
	})

	t.Run("pay", func(t *testing.T) {
		// 这个用户下单不被要求验证，只有支付被要求。订单 3 秒（E2E_PAYMENT_TIMEOUT）后超时关单，下面几步都在这之内。
		o := mustCreateOrder(t, payUser, sku, 1)
		id := wantRisk(t, riskPay(t, payUser, o.OrderID, "", ""), "RISK_VERIFY_REQUIRED")
		if r := riskVerify(t, payUser, "pay", id, "wrong"); r.status != http.StatusForbidden || r.errorCode() != "RISK_VERIFY_FAILED" {
			t.Fatalf("wrong answer: status %d: %s, want 403 RISK_VERIFY_FAILED", r.status, r.body)
		}
		// 绑定场景：下单场景的凭证不能用来支付。
		orderToken := mustRiskToken(t, payUser, "order_submit", "")
		wantRisk(t, riskPay(t, payUser, o.OrderID, orderToken, ""), "RISK_VERIFY_REQUIRED")

		payToken := mustRiskToken(t, payUser, "pay", id)
		if r := riskPay(t, payUser, o.OrderID, payToken, "success"); r.status != http.StatusAccepted {
			t.Fatalf("pay with the token: status %d: %s, want 202", r.status, r.body)
		}
		waitWaivedRecord(t, db, payUser, riskv1.Scene_SCENE_PAY)
		wantRisk(t, riskPay(t, payUser, o.OrderID, payToken, "success"), "RISK_VERIFY_REQUIRED")
	})

	t.Run("claim", func(t *testing.T) {
		batch := riskBatch(t)
		id := wantRisk(t, riskClaim(t, claimUser, batch, ""), "RISK_VERIFY_REQUIRED")
		token := mustRiskToken(t, claimUser, "coupon_claim", id)
		claim := func() response {
			return riskCallToken(t, http.MethodPost, "/api/v1/coupon-batches/"+batch+"/claim", claimUser, newKey(), "", token, nil)
		}
		wantClaimed(t, claim(), "claim with the token")
		waitWaivedRecord(t, db, claimUser, riskv1.Scene_SCENE_COUPON_CLAIM)
		wantRisk(t, claim(), "RISK_VERIFY_REQUIRED")
	})

	t.Run("reject does not spend the token", func(t *testing.T) {
		token := mustRiskToken(t, rejectUser, "order_submit", "")
		// 拒绝和要求验证同时命中，取最严的拒绝；凭证只免验证，免不了拒绝。
		wantRisk(t, riskSubmitToken(t, rejectUser, sku, badDevice, token), "RISK_REJECTED")
		// 换一台设备只剩要求验证：同一个凭证还没被用过，这次通过，之后才算用掉。
		wantAccepted(t, riskSubmitToken(t, rejectUser, sku, "", token), "submit with the token after a rejected try")
		wantRisk(t, riskSubmitToken(t, rejectUser, sku, "", token), "RISK_VERIFY_REQUIRED")
	})
}

// ---------- 9b：事件喂的计数（设计文档 9b 第 2 节、ADR-0077） ----------

// riskEventWait 是从造出事件到规则读到计数的上限：订单或支付服务发事件（本地消息表转发）、
// 风控的 risk.features 消费、写 Redis。正常是几百毫秒。
const riskEventWait = 20 * time.Second

// 一个用户取消了 3 单之后下单被拒；只取消了 2 单的用户不被拒。
// 计数只数 order.cancelled：轮询时受理的单 3 秒后超时关单（order.closed），不会混进来。
func TestRiskEventFedCancelledOrders(t *testing.T) {
	requireRisk(t)
	restoreRiskBaseline(t)
	sku := newSKU(t, 1000)
	user, control := newUser(), newUser()
	publishRiskCounters(t, sku,
		[]map[string]any{{
			"name": "user.e2e_cancelled_1h", "kind": "distinct", "dim": "user", "member": "order",
			"events": []string{"order.cancelled"}, "window": "1h", "buckets": 6,
		}},
		riskRule{
			ID: "e2e.many_cancelled", Scene: "order_submit",
			Expr:   fmt.Sprintf("(req.user_id == %d || req.user_id == %d) && user.e2e_cancelled_1h >= 3", user, control),
			Action: "reject", Reason: "E2E_MANY_CANCELLED", Mode: "enforce",
		},
	)

	cancelN := func(u int64, n int) {
		t.Helper()
		for range n {
			o := mustCreateOrder(t, u, sku, 1)
			if got := cancelOrder(t, u, o.OrderID); got.Status != "cancelled" {
				t.Fatalf("cancel %s: status %q, want cancelled", o.OrderID, got.Status)
			}
		}
	}
	// 对照的用户先取消：等到被测的用户被拦时，它的两次取消早就被数过了。
	cancelN(control, 2)
	cancelN(user, 3)
	start := time.Now()
	waitRiskRejected(t, "the user with 3 cancelled orders to be rejected", func() response { return riskSubmit(t, user, sku) })
	t.Logf("cancelled-order events reached the rule %v after the last cancel", time.Since(start).Round(time.Millisecond))

	wantAccepted(t, riskSubmit(t, control, sku), "submit of the user with 2 cancelled orders")
	// 对照组不被拦要有意义，得确认它的两次取消确实数到了：留痕里记着求值时的特征值。
	wantRiskFeatureSeen(t, control, riskv1.Scene_SCENE_ORDER_SUBMIT, "user.e2e_cancelled_1h", 2)
}

// 一个用户 3 笔订单各有一次失败的支付之后，再支付被拒；只有 2 次失败的用户照常支付。
// 一笔订单只有一张支付单（重复支付不会多出失败的支付单），所以每次失败用一笔新订单。
// 轮询时用成功的支付：计数只数 payment.failed，不会因为轮询多出来。
func TestRiskEventFedFailedPayments(t *testing.T) {
	requireRisk(t)
	restoreRiskBaseline(t)
	sku := newSKU(t, 1000)
	user, control := newUser(), newUser()
	publishRiskCounters(t, sku,
		[]map[string]any{{
			"name": "user.e2e_pay_failed_10m", "kind": "distinct", "dim": "user", "member": "payment",
			"events": []string{"payment.failed"}, "window": "10m", "buckets": 10,
		}},
		riskRule{
			ID: "e2e.many_pay_failed", Scene: "pay",
			Expr:   fmt.Sprintf("(req.user_id == %d || req.user_id == %d) && user.e2e_pay_failed_10m >= 3", user, control),
			Action: "reject", Reason: "E2E_MANY_PAY_FAILED", Mode: "enforce",
		},
	)

	failN := func(u int64, n int) {
		t.Helper()
		for range n {
			o := mustCreateOrder(t, u, sku, 1)
			if r := riskPay(t, u, o.OrderID, "", "failure"); r.status != http.StatusAccepted {
				t.Fatalf("pay %s: status %d: %s, want 202", o.OrderID, r.status, r.body)
			}
			eventually(t, 10*time.Second, "payment of "+o.OrderID+" to fail", func() bool {
				p, found := getPayment(t, u, o.OrderID)
				return found && p.Status == "failed"
			})
		}
	}
	failN(control, 2)
	failN(user, 3)
	start := time.Now()
	waitRiskRejected(t, "the user with 3 failed payments to be rejected at pay", func() response {
		return riskPay(t, user, mustCreateOrder(t, user, sku, 1).OrderID, "", "success")
	})
	t.Logf("failed-payment events reached the rule %v after the last failure", time.Since(start).Round(time.Millisecond))

	o := mustCreateOrder(t, control, sku, 1)
	if r := riskPay(t, control, o.OrderID, "", "success"); r.status != http.StatusAccepted {
		t.Fatalf("pay of the user with 2 failed payments: status %d: %s, want 202", r.status, r.body)
	}
	wantRiskFeatureSeen(t, control, riskv1.Scene_SCENE_PAY, "user.e2e_pay_failed_10m", 2)
}

// wantRiskFeatureSeen 要求这个用户在这个场景下有一条记录的特征值等于 want，并且没有一条记录超过 want。
// 用在对照组上：证明它的事件被数到了，只是没到阈值。
func wantRiskFeatureSeen(t *testing.T, user int64, scene riskv1.Scene, name string, want int64) {
	t.Helper()
	db := openRiskDB(t)
	waitRiskRecord(t, db, user, scene, fmt.Sprintf("a decision with %s = %d", name, want), func(r *riskv1.DecisionRecord) bool {
		v, ok := riskFeature(r, name)
		if ok && v > want {
			t.Fatalf("decision %d of user %d has %s = %d, want at most %d", r.GetDecisionId(), user, name, v, want)
		}
		return ok && v == want
	})
}

// waitRiskRejected 反复发 try 发出的请求，直到它被风控拒绝（403 RISK_REJECTED），最多 riskEventWait。
// 受理（202）和被限流（429）都接着问；间隔 riskPoll，守住按用户的限流。
func waitRiskRejected(t *testing.T, what string, try func() response) {
	t.Helper()
	deadline := time.Now().Add(riskEventWait)
	for {
		last := try()
		if last.status == http.StatusForbidden && last.errorCode() == "RISK_REJECTED" {
			wantRisk(t, last, "RISK_REJECTED")
			return
		}
		if last.status != http.StatusAccepted && last.status != http.StatusTooManyRequests {
			t.Fatalf("waiting for %s: status %d: %s", what, last.status, last.body)
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s; last status %d: %s", riskEventWait, what, last.status, last.body)
		}
		time.Sleep(riskPoll)
	}
}

// ---------- 9b：离线回放（设计文档 9b 第 3 节） ----------

// 冒烟：对 e2e 的留痕回放基线规则集，输出是合法的 JSON，扫到的条数大于 0。
// 放在文件最后：前面的风控用例已经留下了不少记录。单独跑时先自己下一单，留一条通过的记录。
func TestRiskReplaySmoke(t *testing.T) {
	requireRisk(t)
	sku := newSKU(t, 1000)
	wantAccepted(t, riskSubmit(t, newUser(), sku), "submit to leave a decision record")
	abs, err := filepath.Abs(riskBaselineFile)
	if err != nil {
		t.Fatal(err)
	}
	var res map[string]any
	eventually(t, 10*time.Second, "replay to scan at least one decision", func() bool {
		res = riskAdmin(t, "replay", "-file", abs, "-since", "1h")
		n, _ := res["scanned"].(float64)
		return n > 0
	})
	rules, ok := res["rules"].([]any)
	if !ok || len(rules) == 0 {
		t.Fatalf("replay printed no per-rule stats: %v", res)
	}
	if _, ok := res["changes"].(map[string]any); !ok {
		t.Fatalf("replay printed no decision changes: %v", res)
	}
	t.Logf("replay scanned %v, replayed %v, verify_waived %v", res["scanned"], res["replayed"], res["verify_waived"])
}
