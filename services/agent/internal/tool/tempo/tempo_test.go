package tempo

import (
	"encoding/json/jsontext"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

var now = time.Date(2026, 11, 24, 3, 0, 0, 0, time.UTC)

// fakeTempo 记下每次请求，按 handler 回应。
type fakeTempo struct {
	mu      sync.Mutex
	paths   []string
	queries []url.Values
	handler http.HandlerFunc
}

func (f *fakeTempo) requests() (paths []string, queries []url.Values) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.paths...), append([]url.Values(nil), f.queries...)
}

func newTools(t *testing.T, h http.HandlerFunc, hidden *tool.Hidden) (search, trace tool.Tool, f *fakeTempo) {
	t.Helper()
	f = &fakeTempo{handler: h}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.paths = append(f.paths, r.URL.Path)
		f.queries = append(f.queries, r.URL.Query())
		f.mu.Unlock()
		f.handler(w, r)
	}))
	t.Cleanup(srv.Close)
	tools := New(Config{BaseURL: srv.URL + "/", HTTP: srv.Client(), Now: func() time.Time { return now }, Hidden: hidden})
	return tools[0], tools[1], f
}

func reply(body string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
}

func call(t *testing.T, tl tool.Tool, input string) (tool.Result, error) {
	t.Helper()
	return tl.Call(t.Context(), jsontext.Value(input))
}

func mustCall(t *testing.T, tl tool.Tool, input string) string {
	t.Helper()
	res, err := call(t, tl, input)
	if err != nil {
		t.Fatalf("call %s: %v", input, err)
	}
	if len(res.Raw) == 0 {
		t.Error("Raw is empty")
	}
	return res.Text
}

func wantAll(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(text, p) {
			t.Errorf("text does not contain %q:\n%s", p, text)
		}
	}
}

func wantNone(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if strings.Contains(text, p) {
			t.Errorf("text contains %q:\n%s", p, text)
		}
	}
}

// nanos 是 now 之前 sec 秒再加 off 毫秒的纳秒时间戳（字符串，和 Tempo 一样）。
func nanos(sec, offMs float64) string {
	return strconv.FormatInt(now.Add(-time.Duration(sec*float64(time.Second))).Add(time.Duration(offMs*float64(time.Millisecond))).UnixNano(), 10)
}

// 一条按 Tempo v3.1.1 的形状写的搜索结果：一条 31 位的链路号（Tempo 去掉了开头的 0），一条不到 1ms 没有 durationMs 的。
var searchBody = `{"traces":[` +
	`{"traceID":"c3e1c4e7c76c2d58c59036b12f9a784","rootServiceName":"gateway","rootTraceName":"POST /api/v1/orders","startTimeUnixNano":"` + nanos(120, 0) + `","durationMs":41,` +
	`"spanSet":{"spans":[` +
	`{"spanID":"b6766cd23e602aed","name":"mysql commit","startTimeUnixNano":"` + nanos(120, 30) + `","durationNanos":"9000000","attributes":[{"key":"service.name","value":{"stringValue":"order"}},{"key":"status","value":{"stringValue":"unset"}},{"key":"k8s.namespace.name","value":{"stringValue":"oppenheimer"}}]},` +
	`{"spanID":"c48a4525630cc5e5","name":"oppenheimer.order.v1.OrderService/SubmitOrder","startTimeUnixNano":"` + nanos(120, 2) + `","durationNanos":"35000000","attributes":[{"key":"service.name","value":{"stringValue":"order"}},{"key":"status","value":{"stringValue":"error"}},{"key":"rpc.method","value":{"stringValue":"SubmitOrder"}}]}` +
	`],"matched":23},` +
	`"serviceStats":{"order":{"spanCount":23},"gateway":{"spanCount":3}}},` +
	`{"traceID":"203deefb1569d207c554046716c3e2ec","rootServiceName":"order","rootTraceName":"process order.close.delay","startTimeUnixNano":"` + nanos(60, 0) + `",` +
	`"spanSets":[{"spans":[{"spanID":"1370b08e1721818c","startTimeUnixNano":"` + nanos(60, 0.1) + `","durationNanos":"446544","attributes":[{"key":"service.name","value":{"stringValue":"order"}}]}],"matched":1}],` +
	`"serviceStats":{"order":{"spanCount":7}}}` +
	`],"metrics":{"inspectedBytes":"568903","completedJobs":3,"totalJobs":3}}`

func TestSearchParamsAndText(t *testing.T) {
	s, _, f := newTools(t, reply(searchBody), nil)
	text := mustCall(t, s, `{"traceql":"{ resource.service.name = \"order\" }"}`)
	paths, qs := f.requests()
	if len(paths) != 1 || paths[0] != "/api/search" {
		t.Fatalf("requests = %v", paths)
	}
	want := map[string]string{
		"q":     `{ resource.service.name = "order" } | select(name, status, resource.service.name, resource.k8s.namespace.name)`,
		"start": strconv.FormatInt(now.Add(-15*time.Minute).Unix(), 10),
		"end":   strconv.FormatInt(now.Unix(), 10),
		"limit": "10", "spss": "3",
	}
	for k, v := range want {
		if got := qs[0].Get(k); got != v {
			t.Errorf("%s = %q, want %q", k, got, v)
		}
	}
	wantAll(t, text,
		"2 traces between 2026-11-24T02:45:00Z and 2026-11-24T03:00:00Z, newest first.",
		// 补成 32 位；新的在前。
		"trace 203deefb1569d207c554046716c3e2ec  start 2026-11-24T02:59:00.000Z  duration <1ms  root order \"process order.close.delay\"",
		"trace 0c3e1c4e7c76c2d58c59036b12f9a784  start 2026-11-24T02:58:00.000Z  duration 41ms  root gateway \"POST /api/v1/orders\"",
		"spans per service: gateway 3, order 23",
		"matched 23 spans, the first 2:",
		// 按开始时间排；出错的写状态，unset 不写；命名空间不给模型看。
		"    +2.0ms 35.0ms order \"oppenheimer.order.v1.OrderService/SubmitOrder\" rpc.method=SubmitOrder status=error\n    +30.0ms 9.0ms order \"mysql commit\"",
		"matched 1 spans:\n    +0.10ms 0.45ms order\n",
	)
	wantNone(t, text, "unset", "oppenheimer\n", "k8s.namespace", "limit of")
	if strings.Index(text, "203deefb") > strings.Index(text, "0c3e1c4e") {
		t.Errorf("want the newest trace first:\n%s", text)
	}
}

func TestSearchRangeAndLimit(t *testing.T) {
	s, _, f := newTools(t, reply(searchBody), nil)
	text := mustCall(t, s, `{"traceql":"{}","start":"2026-11-24T01:00:00Z","end":"-30m","limit":2}`)
	_, qs := f.requests()
	if qs[0].Get("start") != strconv.FormatInt(time.Date(2026, 11, 24, 1, 0, 0, 0, time.UTC).Unix(), 10) ||
		qs[0].Get("end") != strconv.FormatInt(now.Add(-30*time.Minute).Unix(), 10) || qs[0].Get("limit") != "2" {
		t.Errorf("query = %v", qs[0])
	}
	wantAll(t, text, "This is the limit of 2: there are probably more")

	text = mustCall(t, s, `{"traceql":"{}","limit":100}`)
	_, qs = f.requests()
	if qs[1].Get("limit") != "30" {
		t.Errorf("limit = %s, want 30", qs[1].Get("limit"))
	}
	wantAll(t, text, "limit 100 was lowered to the maximum of 30")

	for _, in := range []string{`{}`, `{"traceql":"  "}`, `{"traceql":"{}","limit":-1}`, `{"traceql":"{}","start":"-5m","end":"-10m"}`, `{"traceql":"{}","since":"-5m"}`} {
		if _, err := call(t, s, in); err == nil {
			t.Errorf("%s: want an error", in)
		}
	}
}

func TestSearchEmpty(t *testing.T) {
	s, _, _ := newTools(t, reply(`{"traces":[],"metrics":{}}`), nil)
	text := mustCall(t, s, `{"traceql":"{ span.http.route = \"/nope\" }"}`)
	wantAll(t, text, "No traces matched", "sampled", "misspelled attribute name or value", "Loosen the conditions", "different time range")
}

func TestSearchBadTraceQL(t *testing.T) {
	// 两次都是 400：接了 select 的一次，原查询重发的一次；报的是原查询的错。
	s, _, f := newTools(t, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "invalid TraceQL query: parse error at line 1, col 3: unknown identifier: foo", http.StatusBadRequest)
	}, nil)
	_, err := call(t, s, `{"traceql":"{ foo = 1 }"}`)
	if err == nil {
		t.Fatal("want an error")
	}
	for _, p := range []string{"rejected the TraceQL query (HTTP 400)", "unknown identifier: foo", "fix the query"} {
		if !strings.Contains(err.Error(), p) {
			t.Errorf("error %q does not contain %q", err, p)
		}
	}
	_, qs := f.requests()
	if len(qs) != 2 || qs[1].Get("q") != "{ foo = 1 }" {
		t.Errorf("want a retry with the original query, got %v", qs)
	}
}

func TestSearchFallsBackWithoutSelect(t *testing.T) {
	// Tempo 不接受接上去的 select 时，用原查询重发，结果照常给出。
	s, _, f := newTools(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Query().Get("q"), "select(") {
			http.Error(w, "invalid TraceQL query", http.StatusBadRequest)
			return
		}
		reply(searchBody)(w, r)
	}, nil)
	text := mustCall(t, s, `{"traceql":"{ duration > 5ms }"}`)
	wantAll(t, text, "2 traces")
	if _, qs := f.requests(); len(qs) != 2 {
		t.Errorf("requests = %d, want 2", len(qs))
	}
}

func TestSearchServerError(t *testing.T) {
	s, _, f := newTools(t, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "internal error", http.StatusInternalServerError)
	}, nil)
	_, err := call(t, s, `{"traceql":"{}"}`)
	if err == nil || !strings.Contains(err.Error(), "HTTP 500: internal error") {
		t.Errorf("err = %v", err)
	}
	if _, qs := f.requests(); len(qs) != 1 {
		t.Errorf("a 500 must not be retried, got %d requests", len(qs))
	}
}

func TestSearchHidden(t *testing.T) {
	ns := func(svc, n string) string {
		return `[{"key":"service.name","value":{"stringValue":"` + svc + `"}},{"key":"k8s.namespace.name","value":{"stringValue":"` + n + `"}}]`
	}
	body := `{"traces":[` +
		`{"traceID":"11111111111111111111111111111111","rootServiceName":"chaos-daemon","rootTraceName":"inject netem","startTimeUnixNano":"` + nanos(30, 0) + `","durationMs":3,` +
		`"spanSets":[{"spans":[{"spanID":"a","name":"inject","startTimeUnixNano":"` + nanos(30, 0) + `","durationNanos":"1","attributes":` + ns("chaos-daemon", "chaos-mesh") + `}],"matched":1}],"serviceStats":{"chaos-daemon":{"spanCount":1}}},` +
		`{"traceID":"22222222222222222222222222222222","rootServiceName":"gateway","rootTraceName":"GET /x","startTimeUnixNano":"` + nanos(20, 0) + `","durationMs":3,` +
		`"spanSets":[{"spans":[` +
		`{"spanID":"b","name":"chaos call","startTimeUnixNano":"` + nanos(20, 1) + `","durationNanos":"1","attributes":` + ns("chaos-daemon", "chaos-mesh") + `},` +
		`{"spanID":"c","name":"GET /x","startTimeUnixNano":"` + nanos(20, 0) + `","durationNanos":"1","attributes":` + ns("gateway", "oppenheimer") + `}],"matched":2}],` +
		`"serviceStats":{"gateway":{"spanCount":1},"chaos-daemon":{"spanCount":1}}}` +
		`]}`
	s, _, _ := newTools(t, reply(body), tool.NewHidden("chaos-mesh", ""))
	text := mustCall(t, s, `{"traceql":"{}"}`)
	wantNone(t, text, "chaos", "inject", "1111111")
	wantAll(t, text, "1 traces", "trace 22222222222222222222222222222222", "spans per service: gateway 1\n", `"GET /x"`)
}

func TestDefsAreStable(t *testing.T) {
	s, tr, _ := newTools(t, reply(`{}`), nil)
	if s.Def().Name != SearchName || tr.Def().Name != TraceName {
		t.Errorf("names = %s, %s", s.Def().Name, tr.Def().Name)
	}
	if !strings.Contains(s.Def().Description, "tempo_trace") || !strings.Contains(s.Def().Description, "select(") {
		t.Error("the search description must point at tempo_trace and select")
	}
}
