package tempo

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// tspan 是测试里的一个 span。id、parent 原样写进 spanId、parentSpanId（Tempo 给的是 base64）；parent 空的是根。
type tspan struct {
	id, parent, name, kind string
	startMs, durMs         float64
	attrs                  string // 属性的 JSON 数组，空的是 []
	errMsg                 string // 不空时 status 是 ERROR
}

// tres 是一个资源（一个 Pod）和它的 span。
type tres struct {
	svc, ns, pod string
	spans        []tspan
}

// traceBody 按 /api/v2/traces/<id> 的形状拼响应。时间相对 now 之前 60 秒。
func traceBody(rs ...tres) string {
	var parts []string
	for _, r := range rs {
		var spans []string
		for _, s := range r.spans {
			attrs := s.attrs
			if attrs == "" {
				attrs = "[]"
			}
			status := `{}`
			if s.errMsg != "" {
				status = fmt.Sprintf(`{"code":"STATUS_CODE_ERROR","message":%q}`, s.errMsg)
			}
			parent := ""
			if s.parent != "" {
				parent = fmt.Sprintf(`"parentSpanId":%q,`, s.parent)
			}
			spans = append(spans, fmt.Sprintf(`{"traceId":"GSXC5DfNdSR7KxfjrKbSvQ==","spanId":%q,%s"name":%q,"kind":"SPAN_KIND_%s","startTimeUnixNano":"%s","endTimeUnixNano":"%s","attributes":%s,"status":%s}`,
				s.id, parent, s.name, s.kind, nanos(60, s.startMs), nanos(60, s.startMs+s.durMs), attrs, status))
		}
		parts = append(parts, fmt.Sprintf(`{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":%q}},{"key":"k8s.pod.name","value":{"stringValue":%q}},{"key":"k8s.namespace.name","value":{"stringValue":%q}}]},"scopeSpans":[{"scope":{"name":"x"},"spans":[%s]}]}`,
			r.svc, r.pod, r.ns, strings.Join(spans, ",")))
	}
	return `{"trace":{"resourceSpans":[` + strings.Join(parts, ",") + `]},"metrics":{"inspectedBytes":"1"}}`
}

const traceID = "1925c2e4dfcd7524fb2b17e3acad2bd0"

func rpc(method string) string {
	return `[{"key":"rpc.system.name","value":{"stringValue":"grpc"}},{"key":"rpc.method","value":{"stringValue":"` + method + `"}},{"key":"rpc.response.status_code","value":{"stringValue":"OK"}}]`
}

// orderTrace 是 gateway 调 order（中间丢了 80ms）、gateway 调 payment（payment 没有 span）、order 调 inventory（差 2ms，不标）。
// id 用的是 Tempo 那样的 base64，带 + 和 /。
func orderTrace() string {
	return traceBody(
		tres{"gateway", "oppenheimer", "gateway-abc", []tspan{
			{"/ZTYpl+Kqes=", "", "POST /api/v1/orders", "SERVER", 0, 100, `[{"key":"http.route","value":{"stringValue":"/api/v1/orders"}},{"key":"http.response.status_code","value":{"intValue":"500"}}]`, ""},
			{"2oJyc0b/Lh4=", "/ZTYpl+Kqes=", "oppenheimer.order.v1.OrderService/SubmitOrder", "CLIENT", 5, 90, rpc("oppenheimer.order.v1.OrderService/SubmitOrder"), ""},
			{"MSDUrFp3acc=", "/ZTYpl+Kqes=", "oppenheimer.payment.v1.PaymentService/Pay", "CLIENT", 96, 3, rpc("oppenheimer.payment.v1.PaymentService/Pay"), ""},
			{"evalsha0000=", "/ZTYpl+Kqes=", "evalsha", "CLIENT", 1, 0.5, `[{"key":"db.system","value":{"stringValue":"redis"}}]`, ""},
		}},
		tres{"order", "oppenheimer", "order-xyz", []tspan{
			{"UV1TWOqbhMU=", "2oJyc0b/Lh4=", "oppenheimer.order.v1.OrderService/SubmitOrder", "SERVER", 45, 10, rpc("oppenheimer.order.v1.OrderService/SubmitOrder"), ""},
			{"BXqzY88NaR4=", "UV1TWOqbhMU=", "mysql INSERT", "CLIENT", 46, 1, `[{"key":"db.namespace","value":{"stringValue":"order_db_0"}},{"key":"db.query.text","value":{"stringValue":"INSERT INTO orders_0"}}]`, "Error 1062: duplicate entry"},
			{"jSZG2+HgCLo=", "UV1TWOqbhMU=", "oppenheimer.inventory.v1.InventoryService/Reserve", "CLIENT", 47, 7, rpc("oppenheimer.inventory.v1.InventoryService/Reserve"), ""},
		}},
		tres{"inventory", "oppenheimer", "inventory-1", []tspan{
			{"7akkW7WiU78=", "jSZG2+HgCLo=", "oppenheimer.inventory.v1.InventoryService/Reserve", "SERVER", 48, 5, rpc("oppenheimer.inventory.v1.InventoryService/Reserve"), ""},
		}},
	)
}

func TestTraceTreeAndGaps(t *testing.T) {
	_, tr, f := newTools(t, reply(orderTrace()), nil)
	text := mustCall(t, tr, `{"trace_id":"`+traceID+`"}`)
	if paths, _ := f.requests(); len(paths) != 1 || paths[0] != "/api/v2/traces/"+traceID {
		t.Errorf("requests = %v", paths)
	}
	wantAll(t, text,
		"Trace "+traceID+": 8 spans, 3 services, 100.0ms from first span start to last span end (starts 2026-11-24T02:59:00.000Z, root gateway \"POST /api/v1/orders\").",
		"Spans per service: gateway 4, inventory 1, order 3. Spans with status error: 1.",
		"1 over 10ms and 20% of the call:\n  gap 80.0ms: gateway -> order \"oppenheimer.order.v1.OrderService/SubmitOrder\" (caller 90.0ms, callee 10.0ms)\n",
		"Calls with no span from the called service: 1",
		// 树：缩进、同级按开始时间、白名单属性（http.route 和 span 名重复，不写）、换了 Pod 才写 Pod。
		"+0.00ms 100.0ms gateway \"POST /api/v1/orders\" SERVER http.response.status_code=500 k8s.pod.name=gateway-abc\n"+
			"  +1.0ms 0.50ms gateway \"evalsha\" CLIENT\n"+
			"  +5.0ms 90.0ms gateway \"oppenheimer.order.v1.OrderService/SubmitOrder\" CLIENT rpc.response.status_code=OK  <<< gap 80.0ms between caller and callee (callee order 10.0ms)\n"+
			"    +45.0ms 10.0ms order \"oppenheimer.order.v1.OrderService/SubmitOrder\" SERVER rpc.response.status_code=OK k8s.pod.name=order-xyz\n"+
			"      +46.0ms 1.0ms order \"mysql INSERT\" CLIENT status=error \"Error 1062: duplicate entry\" db.namespace=order_db_0\n"+
			"      +47.0ms 7.0ms order \"oppenheimer.inventory.v1.InventoryService/Reserve\" CLIENT rpc.response.status_code=OK\n"+
			"        +48.0ms 5.0ms inventory \"oppenheimer.inventory.v1.InventoryService/Reserve\" SERVER rpc.response.status_code=OK k8s.pod.name=inventory-1\n"+
			"  +96.0ms 3.0ms gateway \"oppenheimer.payment.v1.PaymentService/Pay\" CLIENT rpc.response.status_code=OK  <<< no callee span",
	)
	// 2ms 的差不标；调 Redis 的 CLIENT 没有子 span 是正常的，不标；SQL 原文不给；时钟一致时不提醒。
	wantNone(t, text, "gap 2.0ms", "INSERT INTO", "Clocks differ", "Showing")
	if strings.Count(text, "no callee span") != 2 { // 总览一次、那一行一次
		t.Errorf("want exactly one call without a callee:\n%s", text)
	}
}

func TestTraceNoGapSaysLargest(t *testing.T) {
	body := traceBody(tres{"gateway", "oppenheimer", "g", []tspan{
		{"a", "", "GET /x", "SERVER", 0, 20, "", ""},
		{"b", "a", "Get", "CLIENT", 1, 15, rpc("Get"), ""},
	}}, tres{"order", "oppenheimer", "o", []tspan{
		// 被调方比调用方早开始 3ms：两台主机的时钟不一样。
		{"c", "b", "Get", "SERVER", -2, 12, rpc("Get"), ""},
	}})
	_, tr, _ := newTools(t, reply(body), nil)
	text := mustCall(t, tr, `{"trace_id":"`+traceID+`"}`)
	wantAll(t, text, "No gap between a caller and its callee is over 10ms and 20% of the call; the largest is 3.0ms (gateway -> order \"Get\").",
		"Clocks differ between hosts: a callee span lies up to 3.0ms outside")
	wantNone(t, text, "<<<")
}

func TestTraceNotFound(t *testing.T) {
	_, tr, f := newTools(t, reply(`{"trace":{},"metrics":{}}`), nil)
	// 大写、前后空白、Tempo 搜索结果里去掉了开头 0 的 31 位：都认。
	text := mustCall(t, tr, `{"trace_id":"  C3E1C4E7C76C2D58C59036B12F9A784 "}`)
	wantAll(t, text, "No trace with id 0c3e1c4e7c76c2d58c59036b12f9a784 was found", "sampled", "retention", "copied wrong")
	if paths, _ := f.requests(); paths[0] != "/api/v2/traces/0c3e1c4e7c76c2d58c59036b12f9a784" {
		t.Errorf("path = %s", paths[0])
	}

	_, tr, _ = newTools(t, func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "trace not found", http.StatusNotFound) }, nil)
	wantAll(t, mustCall(t, tr, `{"trace_id":"`+traceID+`"}`), "No trace with id")
}

func TestTraceIDFormat(t *testing.T) {
	_, tr, f := newTools(t, reply(`{"trace":{}}`), nil)
	for in, want := range map[string]string{
		`{"trace_id":""}`:    "is empty",
		`{"trace_id":"xyz"}`: "is not hexadecimal",
		`{"trace_id":"1925c2e4-dfcd-7524-fb2b-17e3acad2bd0"}`: "is not hexadecimal",
		`{"trace_id":"` + traceID + `0"}`:                     "is too long",
		`{"trace_id":"b6766cd23e602aed"}`:                     "16 digits is a span id",
		`{}`:                                                  "is empty",
	} {
		_, err := call(t, tr, in)
		if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "32 hexadecimal digits") {
			t.Errorf("%s: err = %v, want %q and the format", in, err, want)
		}
	}
	if _, err := call(t, tr, `{"trace_id":"`+traceID+`","max_spans":-1}`); err == nil {
		t.Error("max_spans -1 was accepted")
	}
	if paths, _ := f.requests(); len(paths) != 0 {
		t.Errorf("bad arguments reached Tempo: %v", paths)
	}
}

func TestTracePruned(t *testing.T) {
	// 根下面 60 个短的 span，其中第 30 个下面有一个出错的；再有一个最慢的。
	spans := []tspan{{"root", "", "process batch", "CONSUMER", 0, 500, "", ""}}
	for i := range 60 {
		spans = append(spans, tspan{fmt.Sprintf("s%d", i), "root", "mysql SELECT", "CLIENT", float64(i), 0.5, "", ""})
	}
	spans = append(spans,
		tspan{"err", "s30", "decode", "INTERNAL", 30.1, 0.1, "", "bad row"},
		tspan{"slow", "root", "mysql commit", "CLIENT", 100, 300, "", ""},
	)
	_, tr, _ := newTools(t, reply(traceBody(tres{"order", "oppenheimer", "o", spans})), nil)
	text := mustCall(t, tr, `{"trace_id":"`+traceID+`","max_spans":10}`)
	wantAll(t, text,
		"Trace "+traceID+": 63 spans",
		"Showing 10 of 63 spans",
		// 出错的连同父 span、最慢的都留着。
		"  +30.0ms 0.50ms order \"mysql SELECT\" CLIENT\n    +30.1ms 0.10ms order \"decode\" INTERNAL status=error \"bad row\"\n",
		"  +100.0ms 300.0ms order \"mysql commit\" CLIENT\n",
		"  [53 more spans under here, longest 0.50ms]",
	)
	if got := strings.Count(text, "\n  +") + strings.Count(text, "\n    +"); got != 9 {
		t.Errorf("want 9 spans below the root, got %d:\n%s", got, text)
	}

	// max_spans 超过上限按上限算，不报错。
	if _, err := call(t, tr, `{"trace_id":"`+traceID+`","max_spans":1000}`); err != nil {
		t.Error(err)
	}
}

func TestTraceByteBudget(t *testing.T) {
	// 300 个带长属性的 span 远超字节上限：按字节数往下压 span 数，说明里写的是实际给了多少。
	long := `[{"key":"server.address","value":{"stringValue":"` + strings.Repeat("x", 110) + `"}}]`
	spans := []tspan{{"root", "", "batch", "SERVER", 0, 1000, "", ""}}
	for i := range 299 {
		spans = append(spans, tspan{fmt.Sprintf("s%d", i), "root", "call", "CLIENT", float64(i), 1, long, ""})
	}
	_, tr, _ := newTools(t, reply(traceBody(tres{"svc", "oppenheimer", "p", spans})), nil)
	text := mustCall(t, tr, `{"trace_id":"`+traceID+`","max_spans":300}`)
	if len(text) > tool.MaxResultBytes {
		t.Errorf("text is %d bytes, over %d", len(text), tool.MaxResultBytes)
	}
	shown := strings.Count(text, "\n  +") + 1
	wantAll(t, text, fmt.Sprintf("Showing %d of 300 spans", shown), fmt.Sprintf("[%d more spans under here", 300-shown))
}

func TestTraceHidden(t *testing.T) {
	body := traceBody(
		tres{"gateway", "oppenheimer", "g", []tspan{{"a", "", "GET /x", "SERVER", 0, 20, "", ""}}},
		// 故障注入工具的 span 夹在中间：当它不存在，它下面的 span 成了没有父 span 的根。
		tres{"chaos-daemon", "chaos-mesh", "chaos-daemon-1", []tspan{{"h", "a", "inject netem delay", "INTERNAL", 1, 10, "", ""}}},
		tres{"order", "oppenheimer", "o", []tspan{{"c", "h", "Get", "SERVER", 2, 5, "", ""}}},
	)
	_, tr, _ := newTools(t, reply(body), tool.NewHidden("chaos-mesh", ""))
	text := mustCall(t, tr, `{"trace_id":"`+traceID+`"}`)
	wantNone(t, text, "chaos", "netem")
	wantAll(t, text, "2 spans, 2 services", "Spans per service: gateway 1, order 1.", "Spans whose parent span is not in this trace: 1 (",
		"+2.0ms 5.0ms order \"Get\" SERVER k8s.pod.name=o  [parent span not in this trace]")

	// 全是隐藏的：和找不到一样。
	_, tr, _ = newTools(t, reply(traceBody(tres{"chaos-daemon", "chaos-mesh", "c", []tspan{{"h", "", "inject", "INTERNAL", 0, 1, "", ""}}})), tool.NewHidden("chaos-mesh", ""))
	wantAll(t, mustCall(t, tr, `{"trace_id":"`+traceID+`"}`), "No trace with id")
}

func TestAttrValues(t *testing.T) {
	body := traceBody(tres{"svc", "oppenheimer", "p", []tspan{{
		"a", "", "x", "SERVER", 0, 1,
		`[{"key":"http.response.status_code","value":{"intValue":"503"}},{"key":"db.role","value":{"boolValue":true}},{"key":"server.address","value":{"doubleValue":1.5}},{"key":"rpc.method","value":{"arrayValue":{"values":[]}}}]`, "",
	}}})
	_, tr, _ := newTools(t, reply(body), nil)
	wantAll(t, mustCall(t, tr, `{"trace_id":"`+traceID+`"}`), "http.response.status_code=503 db.role=true server.address=1.5 k8s.pod.name=p")
}
