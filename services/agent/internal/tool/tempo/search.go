package tempo

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

const (
	// SearchName 是 tempo_search 的工具名。
	SearchName = "tempo_search"

	defaultSearchLimit = 10
	maxSearchLimit     = 30
	// spansPerSet 是每条链路最多返回几个匹配的 span（Tempo 的 spss 参数）。
	spansPerSet = 3
	// maxAttrBytes 是一个属性值给模型看的上限。
	maxAttrBytes = 120
	// autoSelect 接在模型的查询后面：匹配的 span 默认只带 service.name（结构查询 >> 连它也没有），没有 span 名和状态；
	// 命名空间用来认出隐藏的命名空间里的 span（tool.Hidden），不给模型看。
	// 对着 Tempo v3.1.1 试过：接在 count()、by()、>>、已有的 select(...) 后面都可以（select 可以连着写）。
	// 万一 Tempo 不接受（HTTP 400），用原查询重发一次。
	autoSelect = " | select(name, status, resource.service.name, resource." + namespaceAttr + ")"
)

const searchDescription = `Search Tempo for distributed traces with a TraceQL query over a time range (default: the last 15 minutes). ` +
	`Traces are sampled: only some requests have a trace, so an empty result does not prove that something did not happen. ` +
	`Each trace found is shown with its trace id, start time, total duration, root service and root span, the number of spans per service, ` +
	`and the first few spans that matched the query (with their name, status, duration and any attributes you select). ` +
	`TraceQL quick reference: by service { resource.service.name = "order" }; slow spans { duration > 500ms }; ` +
	`failed spans { status = error }; span attributes { span.http.route = "/api/v1/orders" }, ` +
	`{ span.rpc.method = "oppenheimer.order.v1.OrderService/SubmitOrder" }, { span.db.namespace = "order_db_0" }; ` +
	`combine conditions with && and ||, e.g. { resource.service.name = "order" && duration > 200ms }; ` +
	`structure: { resource.service.name = "gateway" } >> { status = error } matches error spans anywhere below a gateway span; ` +
	`append | select(span.http.route, span.rpc.method) to see more attributes of the matched spans. ` +
	`Strings need double quotes and durations need a unit (ms, s). ` +
	`Once you have a trace id, call tempo_trace to see the whole trace as a tree with timings, ` +
	`including time lost between a caller and the service it called (network, sidecar proxy, queueing).`

type searchTool struct{ c *client }

type searchArgs struct {
	TraceQL string `json:"traceql"`
	Start   string `json:"start"`
	End     string `json:"end"`
	Limit   int    `json:"limit"`
}

func (t *searchTool) Def() llm.ToolDef {
	return llm.ToolDef{
		Name:        SearchName,
		Description: searchDescription,
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"traceql": map[string]any{"type": "string", "description": `The TraceQL query, e.g. { resource.service.name = "order" && duration > 500ms }.`},
				"start":   map[string]any{"type": "string", "description": `Start of the range: RFC 3339 (2026-11-24T03:00:00Z) or relative to now (-30m). Default -15m.`},
				"end":     map[string]any{"type": "string", "description": `End of the range, same formats. Default now.`},
				"limit":   map[string]any{"type": "integer", "minimum": 1, "maximum": maxSearchLimit, "description": `Maximum number of traces. Default 10, max 30.`},
			},
			"required":             []string{"traceql"},
			"additionalProperties": false,
		},
	}
}

// searchResponse 是 /api/search 的响应。数字多半是字符串。
type searchResponse struct {
	Traces []searchTrace `json:"traces"`
}

type searchTrace struct {
	TraceID           string  `json:"traceID"`
	RootServiceName   string  `json:"rootServiceName"`
	RootTraceName     string  `json:"rootTraceName"`
	StartTimeUnixNano flexInt `json:"startTimeUnixNano"`
	// DurationMs 不到 1ms 时 Tempo 不给。
	DurationMs   *flexInt                   `json:"durationMs"`
	SpanSet      *spanSet                   `json:"spanSet"`
	SpanSets     []spanSet                  `json:"spanSets"`
	ServiceStats map[string]serviceStatsRow `json:"serviceStats"`
}

type spanSet struct {
	Spans   []searchSpan `json:"spans"`
	Matched int          `json:"matched"`
}

type searchSpan struct {
	SpanID            string  `json:"spanID"`
	Name              string  `json:"name"`
	StartTimeUnixNano flexInt `json:"startTimeUnixNano"`
	DurationNanos     flexInt `json:"durationNanos"`
	Attributes        []attr  `json:"attributes"`
}

type serviceStatsRow struct {
	SpanCount int `json:"spanCount"`
}

func (t *searchTool) Call(ctx context.Context, input jsontext.Value) (tool.Result, error) {
	var args searchArgs
	if err := tool.Decode(input, &args); err != nil {
		return tool.Result{}, err
	}
	q := strings.TrimSpace(args.TraceQL)
	if q == "" {
		return tool.Result{}, errors.New(`traceql is required, e.g. { resource.service.name = "order" && duration > 500ms }`)
	}
	limit, clamped := args.Limit, 0
	switch {
	case limit < 0:
		return tool.Result{}, fmt.Errorf("limit %d: must be between 1 and %d", limit, maxSearchLimit)
	case limit == 0:
		limit = defaultSearchLimit
	case limit > maxSearchLimit:
		clamped, limit = limit, maxSearchLimit
	}
	start, end, err := timeRange(args.Start, args.End, t.c.now())
	if err != nil {
		return tool.Result{}, err
	}

	params := url.Values{}
	params.Set("start", strconv.FormatInt(start.Unix(), 10))
	// 向上取整到秒，end 不会早于模型给的时间。
	params.Set("end", strconv.FormatInt(end.Add(time.Second-1).Unix(), 10))
	params.Set("limit", strconv.Itoa(limit))
	params.Set("spss", strconv.Itoa(spansPerSet))
	params.Set("q", q+autoSelect)
	body, err := t.c.get(ctx, "/api/search", params)
	if se, ok := errors.AsType[*statusError](err); ok && se.code == http.StatusBadRequest {
		// 可能是接上去的 select 不被接受，用原查询重发一次；原查询也是 400 时，报的是原查询的错，模型看得懂。
		params.Set("q", q)
		body, err = t.c.get(ctx, "/api/search", params)
	}
	if err != nil {
		if se, ok := errors.AsType[*statusError](err); ok && se.code == http.StatusBadRequest {
			return tool.Result{}, fmt.Errorf("the Tempo server rejected the TraceQL query (HTTP 400): %s; fix the query and try again (see the quick reference in the tool description)", se.text)
		}
		return tool.Result{}, err
	}
	var resp searchResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return tool.Result{}, fmt.Errorf("the Tempo response could not be parsed: %w", err)
	}
	info := searchInfo{start: start, end: end, limit: limit, clamped: clamped, atLimit: len(resp.Traces) >= limit}
	traces := t.visible(resp.Traces)
	return tool.Result{Text: formatSearch(traces, info), Raw: body}, nil
}

// visible 去掉隐藏的命名空间里的 span（当它不存在，tool.Hidden）：匹配的 span 里带着命名空间的（autoSelect 选出来的），
// 在隐藏的命名空间里就丢掉；它们的服务名从各服务的 span 数里去掉；匹配的 span 全被丢掉、或者根服务是这样的服务的链路整条不要。
// 用原查询重发的那一次没有命名空间，筛不了：集群里只有业务的命名空间往 Tempo 送链路，故障注入工具不送。
func (t *searchTool) visible(traces []searchTrace) []searchTrace {
	if t.c.hidden == nil {
		return traces
	}
	out := make([]searchTrace, 0, len(traces))
	for _, tr := range traces {
		hiddenSvc := map[string]bool{}
		sets := tr.sets()
		kept := 0
		for i := range sets {
			sets[i].Spans = slices.DeleteFunc(sets[i].Spans, func(s searchSpan) bool {
				m := attrMap(s.Attributes)
				if t.c.hidden.Namespace(m[namespaceAttr]) {
					hiddenSvc[m["service.name"]] = true
					return true
				}
				return false
			})
			kept += len(sets[i].Spans)
		}
		if len(hiddenSvc) > 0 && (kept == 0 || hiddenSvc[tr.RootServiceName]) {
			continue
		}
		for svc := range hiddenSvc {
			delete(tr.ServiceStats, svc)
		}
		tr.SpanSet, tr.SpanSets = nil, sets
		out = append(out, tr)
	}
	return out
}

// sets 返回这条链路匹配到的 span 组：新版本的 Tempo 给 spanSets，旧的只给 spanSet（两个都给时内容相同）。
func (tr searchTrace) sets() []spanSet {
	if len(tr.SpanSets) > 0 {
		return tr.SpanSets
	}
	if tr.SpanSet != nil {
		return []spanSet{*tr.SpanSet}
	}
	return nil
}

// searchInfo 是格式化结果时要用到的请求参数。
type searchInfo struct {
	start, end time.Time
	limit      int
	clamped    int  // 模型要的 limit 超过上限时是它要的数，否则为 0
	atLimit    bool // Tempo 返回的条数到了 limit
}

func formatSearch(traces []searchTrace, info searchInfo) string {
	var b strings.Builder
	span := fmtRange(info.start, info.end)
	if info.clamped > 0 {
		fmt.Fprintf(&b, "Note: limit %d was lowered to the maximum of %d.\n", info.clamped, maxSearchLimit)
	}
	if len(traces) == 0 {
		fmt.Fprintf(&b, "No traces matched between %s. ", span)
		b.WriteString("Traces are sampled, so no result does not mean the request did not happen. " +
			"A misspelled attribute name or value in the TraceQL (span. vs resource., \"Order\" vs \"order\") also returns nothing instead of an error. " +
			"Loosen the conditions (drop one, lower a duration threshold) or try a different time range.")
		return b.String()
	}
	// Tempo 给的顺序是它先搜到的顺序，不一定按时间；按开始时间排，新的在前。
	traces = slices.Clone(traces)
	slices.SortStableFunc(traces, func(a, b searchTrace) int { return cmp.Compare(b.StartTimeUnixNano, a.StartTimeUnixNano) })

	fmt.Fprintf(&b, "%d traces between %s, newest first.", len(traces), span)
	if info.atLimit {
		fmt.Fprintf(&b, " This is the limit of %d: there are probably more, and Tempo returns the first traces it finds, not the newest or the slowest; "+
			"narrow the TraceQL or the time range to see others.", info.limit)
	}
	b.WriteString("\n")

	var body strings.Builder
	shown := 0
	for _, tr := range traces {
		block := formatSearchTrace(tr)
		if body.Len()+len(block) > textBudget {
			break
		}
		body.WriteString(block)
		shown++
	}
	if shown < len(traces) {
		fmt.Fprintf(&b, "Showing the first %d of %d traces to stay within the size limit; use a smaller limit or a narrower query.\n", shown, len(traces))
	}
	b.WriteString(body.String())
	return strings.TrimRight(b.String(), "\n")
}

func formatSearchTrace(tr searchTrace) string {
	var b strings.Builder
	dur := "<1ms"
	if tr.DurationMs != nil && *tr.DurationMs > 0 {
		dur = strconv.FormatInt(int64(*tr.DurationMs), 10) + "ms"
	}
	fmt.Fprintf(&b, "\ntrace %s  start %s  duration %s  root %s %q\n",
		normalizeID(tr.TraceID), fmtTime(int64(tr.StartTimeUnixNano)), dur, cmp.Or(tr.RootServiceName, "?"), tr.RootTraceName)
	if len(tr.ServiceStats) > 0 {
		parts := make([]string, 0, len(tr.ServiceStats))
		for _, svc := range slices.Sorted(maps.Keys(tr.ServiceStats)) {
			parts = append(parts, fmt.Sprintf("%s %d", svc, tr.ServiceStats[svc].SpanCount))
		}
		fmt.Fprintf(&b, "  spans per service: %s\n", strings.Join(parts, ", "))
	}
	for _, set := range tr.sets() {
		spans := slices.Clone(set.Spans)
		slices.SortStableFunc(spans, func(a, b searchSpan) int { return cmp.Compare(a.StartTimeUnixNano, b.StartTimeUnixNano) })
		if len(spans) < set.Matched {
			fmt.Fprintf(&b, "  matched %d spans, the first %d:\n", set.Matched, len(spans))
		} else {
			fmt.Fprintf(&b, "  matched %d spans:\n", len(spans))
		}
		for _, s := range spans {
			fmt.Fprintf(&b, "    %s\n", formatSearchSpan(s, int64(tr.StartTimeUnixNano)))
		}
	}
	return b.String()
}

// formatSearchSpan 写一个匹配的 span：相对链路开始的偏移、耗时、服务、名字、状态（出错时）、其余选出来的属性。
func formatSearchSpan(s searchSpan, traceStart int64) string {
	m := attrMap(s.Attributes)
	var b strings.Builder
	fmt.Fprintf(&b, "+%s %s %s", fmtDur(int64(s.StartTimeUnixNano)-traceStart), fmtDur(int64(s.DurationNanos)), cmp.Or(m["service.name"], "?"))
	if s.Name != "" {
		fmt.Fprintf(&b, " %q", s.Name)
	}
	for _, k := range slices.Sorted(maps.Keys(m)) {
		v := m[k]
		switch {
		case k == "service.name" || k == namespaceAttr:
			continue
		case k == "status" && v == "unset":
			continue
		}
		fmt.Fprintf(&b, " %s=%s", k, cut(v, maxAttrBytes))
	}
	return b.String()
}

// normalizeID 把 Tempo 搜索结果里的链路号补成 32 位：它去掉了开头的 0（会出现 31 位的），
// 模型拿去和日志里的 trace_id 对不上。
func normalizeID(id string) string {
	id = strings.ToLower(id)
	if n := len(id); n < 32 {
		id = strings.Repeat("0", 32-n) + id
	}
	return id
}

// timeRange 解析 start、end 两个参数，默认最近 15 分钟。
func timeRange(startArg, endArg string, now time.Time) (start, end time.Time, err error) {
	if startArg == "" {
		startArg = "-15m"
	}
	if start, err = tool.ParseTime(startArg, now); err != nil {
		return start, end, fmt.Errorf("start: %w", err)
	}
	if end, err = tool.ParseTime(endArg, now); err != nil {
		return start, end, fmt.Errorf("end: %w", err)
	}
	if !start.Before(end) {
		return start, end, fmt.Errorf("start (%s) must be before end (%s)", start.UTC().Format(time.RFC3339), end.UTC().Format(time.RFC3339))
	}
	return start, end, nil
}

func fmtRange(start, end time.Time) string {
	return start.UTC().Format(time.RFC3339) + " and " + end.UTC().Format(time.RFC3339)
}
