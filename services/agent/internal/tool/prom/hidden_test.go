package prom

import (
	"encoding/json/jsontext"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

func hiddenCall(t *testing.T, body, name, input string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	for _, tl := range New(Config{BaseURL: srv.URL, Now: func() time.Time { return now }, Hidden: tool.NewHidden("chaos-mesh", "")}) {
		if tl.Def().Name == name {
			res, err := tl.Call(t.Context(), jsontext.Value(input))
			if err != nil {
				t.Fatalf("%s %s: %v", name, input, err)
			}
			return res.Text
		}
	}
	t.Fatalf("no tool %s", name)
	return ""
}

func TestHiddenNamespaceSeriesDropped(t *testing.T) {
	series := func(ns, pod string) string {
		return `{"metric":{"__name__":"container_memory_working_set_bytes","namespace":"` + ns + `","pod":"` + pod + `"},"value":[1795489200,"1048576"]}`
	}
	body := `{"status":"success","data":{"resultType":"vector","result":[` + series("chaos-mesh", "chaos-daemon-x") + `,` + series("shop", "order-1") + `]}}`
	text := hiddenCall(t, body, "prom_query", `{"query":"container_memory_working_set_bytes"}`)
	if strings.Contains(text, "chaos") || !strings.Contains(text, "order-1") {
		t.Errorf("want only the shop series:\n%s", text)
	}

	// 只剩隐藏的序列时，和查不到任何东西的回答一样。
	only := `{"status":"success","data":{"resultType":"vector","result":[` + series("chaos-mesh", "chaos-daemon-x") + `]}}`
	none := `{"status":"success","data":{"resultType":"vector","result":[]}}`
	q := `{"query":"container_memory_working_set_bytes{namespace=\"chaos-mesh\"}"}`
	if got, want := hiddenCall(t, only, "prom_query", q), hiddenCall(t, none, "prom_query", q); got != want {
		t.Errorf("hidden-only result:\n%s\nempty result:\n%s", got, want)
	}

	matrix := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"k8s_namespace_name":"chaos-mesh"},"values":[[1795489200,"1"]]},` +
		`{"metric":{"k8s_namespace_name":"shop"},"values":[[1795489200,"2"]]}]}}`
	text = hiddenCall(t, matrix, "prom_query_range", `{"query":"x","start":"-5m"}`)
	if strings.Contains(text, "chaos") || !strings.Contains(text, "shop") {
		t.Errorf("want only the shop series:\n%s", text)
	}
}

func TestHiddenNamespaceAlertsDropped(t *testing.T) {
	alert := func(ns string) string {
		return `{"labels":{"alertname":"ContainerMemoryNearLimit","namespace":"` + ns + `","severity":"warning"},"annotations":{},"state":"firing","activeAt":"2026-11-24T02:00:00Z","value":"0.95"}`
	}
	body := `{"status":"success","data":{"alerts":[` + alert("chaos-mesh") + `,` + alert("shop") + `]}}`
	text := hiddenCall(t, body, "prom_alerts", `{}`)
	if strings.Contains(text, "chaos") || !strings.Contains(text, "1 alerts (1 firing, 0 pending)") {
		t.Errorf("want one alert, the shop one:\n%s", text)
	}

	rules := `{"status":"success","data":{"groups":[{"name":"g","file":"f","rules":[{"type":"alerting","name":"ContainerMemoryNearLimit","query":"x > 0.9","state":"firing","health":"ok","alerts":[` +
		alert("chaos-mesh") + `,` + alert("shop") + `]}]}]}}`
	text = hiddenCall(t, rules, "prom_rule", `{"alertname":"ContainerMemoryNearLimit"}`)
	if strings.Contains(text, "chaos") || !strings.Contains(text, "active alerts: 1 (1 firing, 0 pending)") {
		t.Errorf("want the rule with only the shop alert:\n%s", text)
	}
}

// 隐藏的指标要和写错的指标名得到一样的回答；真的查询发出去的是一条必然为空的。
func TestHiddenMetrics(t *testing.T) {
	var sent []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.FormValue("query")
		sent = append(sent, q)
		kind, result := "vector", `{"metric":{"__name__":"podstat_tcp_out_segs_total","pod":"a"},"value":[1795489200,"1"]},{"metric":{"__name__":"up","pod":"b"},"value":[1795489200,"1"]}`
		if strings.HasSuffix(r.URL.Path, "_range") {
			kind, result = "matrix", `{"metric":{"__name__":"podstat_tcp_out_segs_total","pod":"a"},"values":[[1795489200,"1"]]},{"metric":{"__name__":"up","pod":"b"},"values":[[1795489200,"1"]]}`
		}
		if q == noSeries || strings.Contains(q, "misspelled") {
			result = ""
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"` + kind + `","result":[` + result + `]}}`))
	}))
	t.Cleanup(srv.Close)
	call := func(hide []string, name, query string) string {
		for _, tl := range New(Config{BaseURL: srv.URL, Now: func() time.Time { return now }, HiddenMetrics: hide}) {
			if tl.Def().Name == name {
				input := `{"query":"` + query + `"}`
				if name == "prom_query_range" {
					input = `{"query":"` + query + `","start":"-5m"}`
				}
				res, err := tl.Call(t.Context(), jsontext.Value(input))
				if err != nil {
					t.Fatal(err)
				}
				return res.Text
			}
		}
		return ""
	}
	hide := []string{"podstat_"}
	for _, name := range []string{"prom_query", "prom_query_range"} {
		sent = nil
		got, want := call(hide, name, "rate(podstat_tcp_out_segs_total[5m])"), call(hide, name, "misspelled_total")
		if got != want {
			t.Errorf("%s: hidden metric:\n%s\nmissing metric:\n%s", name, got, want)
		}
		if strings.Contains(strings.Join(sent, "\n"), "podstat_") {
			t.Errorf("%s: the hidden metric was sent to Prometheus: %q", name, sent)
		}
		// 用正则列指标名也看不到它。
		if text := call(hide, name, "{__name__=~'pod.*|up'}"); strings.Contains(text, "podstat") || !strings.Contains(text, "up") {
			t.Errorf("%s: want only up:\n%s", name, text)
		}
		if text := call(nil, name, "podstat_tcp_out_segs_total"); !strings.Contains(text, "podstat_tcp_out_segs_total") {
			t.Errorf("%s: not visible without HiddenMetrics:\n%s", name, text)
		}
	}
}
