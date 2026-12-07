package tempo

import (
	"cmp"
	"context"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

const (
	// TraceName 是 tempo_trace 的工具名。
	TraceName = "tempo_trace"

	defaultMaxSpans = 120
	maxMaxSpans     = 300
	// minSpansForBudget 是按字节数往下压 span 数时的下限，再少就不如直接交给 tool.Cap 截。
	minSpansForBudget = 20

	// gapThreshold、gapFraction 是标出“调用方和被调方之间的差”的门槛：两个都要过。
	// 10ms 以下是正常的网络和边车的开销；比例的门槛挡住长调用上的小差（1 秒的调用差 15ms 不说明什么）。
	gapThreshold = 10 * time.Millisecond
	gapFraction  = 0.2
	// maxGapsListed 是总览里列出差最大的几对。
	maxGapsListed = 5
	// skewNote 是提醒“主机之间时钟不一致”的门槛：被调方的 span 超出调用方的 span 这么多才说。
	// 集群里实测过 15ms 上下的差（被调方比调用方开始得还早）。
	skewNote = time.Millisecond
)

// shownAttrs 是 span 树里每行给的属性（白名单）。别的属性（SQL 原文、用户号这些）太长或者没有诊断价值。
var shownAttrs = []string{
	"http.route", "http.response.status_code",
	"rpc.method", "rpc.response.status_code",
	"db.namespace", "db.role", "server.address",
	"messaging.destination.name",
}

// rpcAttrs 里任何一个在 CLIENT span 上，就说明它调的是一个会自己记 span 的服务（gRPC、HTTP）。
// 调 MySQL、Redis 的 CLIENT span 本来就没有子 span，不该标“没有被调方”。
var rpcAttrs = []string{"rpc.system.name", "rpc.system", "rpc.method", "http.request.method"}

const traceDescription = `Show one whole trace from Tempo as an indented tree of spans (children under their parent, siblings in start order). ` +
	`Each line has the offset from the start of the trace, the duration, the service, the span name, the span kind, the error status and message if it failed, ` +
	`and a few attributes (http.route, http.response.status_code, rpc.method, rpc.response.status_code, db.namespace, db.role, server.address, messaging.destination.name, ` +
	`and the pod where it changes). ` +
	`A CLIENT span whose child is the SERVER span of the called service is marked with the gap between them when the caller waited much longer than the callee worked ` +
	`(over 10ms and over 20% of the call): that time was spent between the two, in the network, a sidecar proxy or a queue, while both ends look healthy; ` +
	`the largest gaps are also listed at the top. A call to another service with no span from that service is marked too. ` +
	`Large traces are trimmed: error spans, the slowest spans, the marked calls and their parents are kept, and the rest is folded into one line per subtree. ` +
	`Get trace ids from tempo_search or from the trace_id field of log lines.`

type traceTool struct{ c *client }

type traceArgs struct {
	TraceID  string `json:"trace_id"`
	MaxSpans int    `json:"max_spans"`
}

func (t *traceTool) Def() llm.ToolDef {
	return llm.ToolDef{
		Name:        TraceName,
		Description: traceDescription,
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"trace_id":  map[string]any{"type": "string", "description": `The trace id: 32 hexadecimal digits, e.g. 4bf92f3577b34da6a3ce929d0e0e4736.`},
				"max_spans": map[string]any{"type": "integer", "minimum": 1, "maximum": maxMaxSpans, "description": `Maximum number of spans shown; the rest is folded. Default 120, max 300.`},
			},
			"required":             []string{"trace_id"},
			"additionalProperties": false,
		},
	}
}

// traceResponse 是 /api/v2/traces/<id> 的响应：OTLP 的 JSON。找不到时是 {"trace":{},"metrics":{}}。
type traceResponse struct {
	Trace struct {
		ResourceSpans []resourceSpans `json:"resourceSpans"`
	} `json:"trace"`
}

type resourceSpans struct {
	Resource struct {
		Attributes []attr `json:"attributes"`
	} `json:"resource"`
	ScopeSpans []struct {
		Spans []otlpSpan `json:"spans"`
	} `json:"scopeSpans"`
}

// otlpSpan 是 OTLP JSON 里的一个 span。这里的 id 是 base64（搜索结果里是十六进制），只用来连父子，不显示。
type otlpSpan struct {
	SpanID            string  `json:"spanId"`
	ParentSpanID      string  `json:"parentSpanId"`
	Name              string  `json:"name"`
	Kind              string  `json:"kind"`
	StartTimeUnixNano flexInt `json:"startTimeUnixNano"`
	EndTimeUnixNano   flexInt `json:"endTimeUnixNano"`
	Attributes        []attr  `json:"attributes"`
	Status            struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"status"`
}

func (t *traceTool) Call(ctx context.Context, input jsontext.Value) (tool.Result, error) {
	var args traceArgs
	if err := tool.Decode(input, &args); err != nil {
		return tool.Result{}, err
	}
	id, err := parseTraceID(args.TraceID)
	if err != nil {
		return tool.Result{}, err
	}
	maxSpans := args.MaxSpans
	switch {
	case maxSpans < 0:
		return tool.Result{}, fmt.Errorf("max_spans %d: must be between 1 and %d", maxSpans, maxMaxSpans)
	case maxSpans == 0:
		maxSpans = defaultMaxSpans
	case maxSpans > maxMaxSpans:
		maxSpans = maxMaxSpans
	}

	body, err := t.c.get(ctx, "/api/v2/traces/"+url.PathEscape(id), nil)
	if se, ok := errors.AsType[*statusError](err); ok && se.code == http.StatusNotFound {
		// 别的版本的 Tempo 找不到时回 404。
		return tool.Result{Text: notFound(id), Raw: []byte(se.text)}, nil
	}
	if err != nil {
		return tool.Result{}, err
	}
	var resp traceResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return tool.Result{}, fmt.Errorf("the Tempo response could not be parsed: %w", err)
	}
	tr := buildTrace(resp, t.c.hidden)
	if tr == nil {
		return tool.Result{Text: notFound(id), Raw: body}, nil
	}
	return tool.Result{Text: tr.format(id, maxSpans), Raw: body}, nil
}

// parseTraceID 核对链路号：32 位十六进制，容忍大写和前后空白。Tempo 的搜索结果会去掉开头的 0，
// 所以 17 到 31 位的在前面补 0；16 位及以下的多半是 span 号。
func parseTraceID(s string) (string, error) {
	id := strings.ToLower(strings.TrimSpace(s))
	bad := func(why string) error {
		return fmt.Errorf("trace_id %q %s: a trace id is 32 hexadecimal digits, e.g. 4bf92f3577b34da6a3ce929d0e0e4736; copy it from tempo_search or from the trace_id field of a log line", s, why)
	}
	if id == "" {
		return "", bad("is empty")
	}
	if _, err := hex.DecodeString(id + strings.Repeat("0", len(id)%2)); err != nil {
		return "", bad("is not hexadecimal")
	}
	switch n := len(id); {
	case n > 32:
		return "", bad("is too long")
	case n <= 16:
		return "", bad("is too short (16 digits is a span id, not a trace id)")
	case n < 32:
		id = strings.Repeat("0", 32-n) + id
	}
	return id, nil
}

func notFound(id string) string {
	return fmt.Sprintf("No trace with id %s was found in Tempo. Traces are sampled, so a request may have no trace at all; "+
		"traces older than the retention period are gone; or the id was copied wrong. "+
		"Use tempo_search to find traces around the time you are interested in.", id)
}

// node 是 span 树的一个节点。
type node struct {
	name, kind, service, pod string
	start, end               int64
	attrs                    map[string]string
	isErr                    bool
	errMsg                   string
	// orphan：有父 span 号，但父 span 不在这条链路里。
	orphan   bool
	parent   *node
	children []*node

	// callee 是这个 CLIENT span 调到的 SERVER span（子 span 里最长的那个），gap 是两者耗时之差。
	callee *node
	gap    int64
	// gapMarked：差过了门槛，在这一行标出来。noCallee：调别的服务的 CLIENT span 没有任何子 span。
	gapMarked, noCallee bool

	// size、longest 是以它为根的子树的 span 数和最长的耗时，折叠时用。
	size    int
	longest int64
	keep    bool
}

func (n *node) dur() int64 { return n.end - n.start }

// trace 是解析好的一条链路。top 是虚拟的根，children 是真的根（没有父 span 或父 span 不在链路里的）。
type trace struct {
	top        *node
	all        []*node
	start, end int64
	services   map[string]int
	errors     int
}

// buildTrace 把 OTLP 的响应连成树。隐藏的命名空间里的 span 当它不存在（tool.Hidden）：它们的子 span 成了“父 span 不在链路里”的根。
// 一个 span 都没有时返回 nil。
func buildTrace(resp traceResponse, hidden *tool.Hidden) *trace {
	byID := map[string]*node{}
	parents := map[*node]string{}
	tr := &trace{top: &node{}, services: map[string]int{}}
	for _, rs := range resp.Trace.ResourceSpans {
		res := attrMap(rs.Resource.Attributes)
		if hidden.Namespace(res[namespaceAttr]) {
			continue
		}
		for _, ss := range rs.ScopeSpans {
			for _, s := range ss.Spans {
				if _, dup := byID[s.SpanID]; dup && s.SpanID != "" {
					continue
				}
				n := &node{
					name: s.Name, kind: strings.TrimPrefix(s.Kind, "SPAN_KIND_"),
					service: cmp.Or(res["service.name"], "?"), pod: res["k8s.pod.name"],
					start: int64(s.StartTimeUnixNano), end: max(int64(s.EndTimeUnixNano), int64(s.StartTimeUnixNano)),
					attrs: attrMap(s.Attributes),
					isErr: s.Status.Code == "STATUS_CODE_ERROR", errMsg: s.Status.Message,
				}
				if n.kind == "UNSPECIFIED" {
					n.kind = ""
				}
				if s.SpanID != "" {
					byID[s.SpanID] = n
				}
				parents[n] = s.ParentSpanID
				tr.all = append(tr.all, n)
			}
		}
	}
	if len(tr.all) == 0 {
		return nil
	}
	tr.start, tr.end = tr.all[0].start, tr.all[0].end
	for _, n := range tr.all {
		tr.start, tr.end = min(tr.start, n.start), max(tr.end, n.end)
		tr.services[n.service]++
		if n.isErr {
			tr.errors++
		}
		p, ok := byID[parents[n]]
		if pid := parents[n]; pid == "" || !ok || p == n {
			n.orphan = pid != ""
			p = tr.top
		}
		n.parent = p
		p.children = append(p.children, n)
	}
	byStart := func(a, b *node) int { return cmp.Or(cmp.Compare(a.start, b.start), cmp.Compare(a.name, b.name)) }
	slices.SortStableFunc(tr.top.children, byStart)
	for _, n := range tr.all {
		slices.SortStableFunc(n.children, byStart)
	}
	for _, n := range tr.all {
		n.markCall()
	}
	tr.top.sizes()
	return tr
}

// markCall 算 CLIENT span 和它调到的 SERVER span 之间的差，过了门槛就标出来。
func (n *node) markCall() {
	if n.kind != "CLIENT" {
		return
	}
	for _, c := range n.children {
		if c.kind == "SERVER" && (n.callee == nil || c.dur() > n.callee.dur()) {
			n.callee = c
		}
	}
	if n.callee == nil {
		n.noCallee = len(n.children) == 0 && slices.ContainsFunc(rpcAttrs, func(k string) bool { return n.attrs[k] != "" })
		return
	}
	n.gap = n.dur() - n.callee.dur()
	n.gapMarked = n.gap > int64(gapThreshold) && float64(n.gap) > gapFraction*float64(n.dur())
}

// sizes 自底向上算每棵子树的 span 数和最长耗时。
func (n *node) sizes() {
	n.size, n.longest = 1, n.dur()
	for _, c := range n.children {
		c.sizes()
		n.size += c.size
		n.longest = max(n.longest, c.longest)
	}
}

// prune 选出要显示的 span，最多 limit 个：根、出错的、标了差的（连同被调方）、没有被调方的、再按耗时从长到短；
// 每选一个连同它的祖先一起选，放不下就跳过。返回选了多少。
func (tr *trace) prune(limit int) int {
	for _, n := range tr.all {
		n.keep = false
	}
	kept := 0
	add := func(n *node) {
		var chain []*node
		for p := n; p != nil && p != tr.top && !p.keep; p = p.parent {
			chain = append(chain, p)
		}
		if len(chain) == 0 || kept+len(chain) > limit {
			return
		}
		for _, p := range chain {
			p.keep = true
		}
		kept += len(chain)
	}
	byDur := slices.Clone(tr.all)
	slices.SortStableFunc(byDur, func(a, b *node) int { return cmp.Compare(b.dur(), a.dur()) })
	for _, n := range tr.top.children {
		add(n)
	}
	for _, n := range byDur {
		if n.isErr {
			add(n)
		}
	}
	for _, n := range tr.gaps() {
		add(n)
		add(n.callee)
	}
	for _, n := range tr.all {
		if n.noCallee {
			add(n)
		}
	}
	for _, n := range byDur {
		add(n)
	}
	return kept
}

// gaps 返回标了差的 CLIENT span，差大的在前。
func (tr *trace) gaps() []*node {
	var out []*node
	for _, n := range tr.all {
		if n.gapMarked {
			out = append(out, n)
		}
	}
	slices.SortStableFunc(out, func(a, b *node) int { return cmp.Compare(b.gap, a.gap) })
	return out
}

func (tr *trace) format(id string, maxSpans int) string {
	total := len(tr.all)
	limit := min(maxSpans, total)
	var tree string
	for {
		kept := tr.prune(limit)
		var b strings.Builder
		tr.writeTree(&b, tr.top, 0)
		tree = b.String()
		if len(tree) <= textBudget || limit <= minSpansForBudget {
			limit = kept
			break
		}
		// 按字节数往下压，留一成余量。
		limit = max(minSpansForBudget, min(limit-1, int(float64(limit)*float64(textBudget)/float64(len(tree))*0.9)))
	}

	var b strings.Builder
	root := tr.top.children[0]
	fmt.Fprintf(&b, "Trace %s: %d spans, %d services, %s from first span start to last span end (starts %s, root %s %q).\n",
		id, total, len(tr.services), fmtDur(tr.end-tr.start), fmtTime(tr.start), root.service, root.name)
	parts := make([]string, 0, len(tr.services))
	for _, svc := range slices.Sorted(maps.Keys(tr.services)) {
		parts = append(parts, fmt.Sprintf("%s %d", svc, tr.services[svc]))
	}
	fmt.Fprintf(&b, "Spans per service: %s. Spans with status error: %d.\n", strings.Join(parts, ", "), tr.errors)
	orphans := 0
	for _, n := range tr.top.children {
		if n.orphan {
			orphans++
		}
	}
	if orphans > 0 {
		fmt.Fprintf(&b, "Spans whose parent span is not in this trace: %d (the parent was not recorded, was dropped, or has not arrived yet); each starts its own tree below, marked [parent span not in this trace].\n", orphans)
	}
	tr.writeGaps(&b)
	if skew := tr.skew(); skew > int64(skewNote) {
		fmt.Fprintf(&b, "Clocks differ between hosts: a callee span lies up to %s outside the caller span that called it, so offsets of different services are not comparable; durations (and the gaps above) are measured on one clock and are reliable.\n", fmtDur(skew))
	}
	noCallee := 0
	for _, n := range tr.all {
		if n.noCallee {
			noCallee++
		}
	}
	if noCallee > 0 {
		fmt.Fprintf(&b, "Calls with no span from the called service: %d, marked \"no callee span\" (the callee did not record a span, its span was dropped, or the call never reached it).\n", noCallee)
	}
	if limit < total {
		fmt.Fprintf(&b, "Showing %d of %d spans: errors, the slowest spans, the marked calls and their parents; the rest is folded into \"[N more spans ...]\" lines. Pass a larger max_spans (up to %d) to see more.\n", limit, total, maxMaxSpans)
	}
	b.WriteString("Tree (+offset from trace start, duration, service, span name, kind, attributes):\n")
	b.WriteString(tree)
	return strings.TrimRight(b.String(), "\n")
}

// skew 返回被调方的 span 超出调用方的 span 最多的那一段（开始得更早或者结束得更晚）：不同主机的时钟不一样。
func (tr *trace) skew() int64 {
	var worst int64
	for _, n := range tr.all {
		if c := n.callee; c != nil {
			worst = max(worst, n.start-c.start, c.end-n.end)
		}
	}
	return worst
}

// writeGaps 在总览里列出差最大的几对；一对都没过门槛时，说出最大的那个差，让模型知道这里看过了、不是没有算。
func (tr *trace) writeGaps(b *strings.Builder) {
	if gaps := tr.gaps(); len(gaps) > 0 {
		fmt.Fprintf(b, "Largest gaps between a caller and its callee (caller's duration minus callee's; time spent in between: network, sidecar proxy, queueing), %d over %s and %.0f%% of the call:\n",
			len(gaps), gapThreshold, gapFraction*100)
		for _, n := range gaps[:min(len(gaps), maxGapsListed)] {
			fmt.Fprintf(b, "  gap %s: %s -> %s %q (caller %s, callee %s)\n", fmtDur(n.gap), n.service, n.callee.service, n.name, fmtDur(n.dur()), fmtDur(n.callee.dur()))
		}
		return
	}
	var best *node
	for _, n := range tr.all {
		if n.callee != nil && (best == nil || n.gap > best.gap) {
			best = n
		}
	}
	if best == nil {
		return
	}
	fmt.Fprintf(b, "No gap between a caller and its callee is over %s and %.0f%% of the call; the largest is %s (%s -> %s %q).\n",
		gapThreshold, gapFraction*100, fmtDur(best.gap), best.service, best.callee.service, best.name)
}

// writeTree 写 n 的子 span，深度 depth。没选中的子 span 折叠成一行。
func (tr *trace) writeTree(b *strings.Builder, n *node, depth int) {
	indent := strings.Repeat("  ", depth)
	folded, longest := 0, int64(0)
	for _, c := range n.children {
		if !c.keep {
			folded += c.size
			longest = max(longest, c.longest)
			continue
		}
		b.WriteString(indent)
		tr.writeSpan(b, c)
		b.WriteString("\n")
		tr.writeTree(b, c, depth+1)
	}
	if folded > 0 {
		fmt.Fprintf(b, "%s[%d more %s under here, longest %s]\n", indent, folded, plural(folded, "span", "spans"), fmtDur(longest))
	}
}

func (tr *trace) writeSpan(b *strings.Builder, n *node) {
	fmt.Fprintf(b, "+%s %s %s %q", fmtDur(n.start-tr.start), fmtDur(n.dur()), n.service, n.name)
	if n.kind != "" {
		b.WriteString(" " + n.kind)
	}
	if n.isErr {
		b.WriteString(" status=error")
		if n.errMsg != "" {
			fmt.Fprintf(b, " %q", cut(n.errMsg, 2*maxAttrBytes))
		}
	}
	for _, k := range shownAttrs {
		v := n.attrs[k]
		// gRPC 的 span 名就是 rpc.method，HTTP 服务端的 span 名是“方法 路由”：重复的不再写一遍。
		if v == "" || v == n.name || strings.HasSuffix(n.name, " "+v) {
			continue
		}
		fmt.Fprintf(b, " %s=%s", k, cut(v, maxAttrBytes))
	}
	if n.pod != "" && (n.parent == tr.top || n.parent.pod != n.pod) {
		fmt.Fprintf(b, " k8s.pod.name=%s", n.pod)
	}
	if n.orphan {
		b.WriteString("  [parent span not in this trace]")
	}
	if n.gapMarked {
		fmt.Fprintf(b, "  <<< gap %s between caller and callee (callee %s %s)", fmtDur(n.gap), n.callee.service, fmtDur(n.callee.dur()))
	}
	if n.noCallee {
		b.WriteString("  <<< no callee span")
	}
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}
