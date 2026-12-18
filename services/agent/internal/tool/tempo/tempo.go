// Package tempo 是查 Tempo 的两个只读工具：tempo_search（用 TraceQL 搜链路）、tempo_trace（看一条链路的 span 树）。
//
// 直接用 net/http 调 Tempo 的 HTTP API，不引入客户端库（设计 3.3）。裁剪规则见设计 3.4：
// 给模型的 Text 是裁过的纯文本，Raw 是 Tempo 返回的原始 JSON。
//
// 这一组在评测里是可选的工具组（eval.Variant.ToolGroups 里的 "tempo"），默认不给。
package tempo

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

const (
	// maxBody 是读 Tempo 响应体的上限。一条几百个 span 的链路是几百 KB，搜索结果更小。
	maxBody = 8 << 20
	// maxErrorBody 是读出错响应体的上限，只用来把 Tempo 的错误信息转给模型。
	maxErrorBody = 4 << 10
	// maxErrorText 是错误信息里引用 Tempo 原话的上限。
	maxErrorText = 500
	// defaultRequestTimeout 是排队时没给 RequestTimeout 的兜底，和 loki 包的一样。
	defaultRequestTimeout = 15 * time.Second
	// textBudget 是给模型的正文能用的字节数：比 tool.MaxResultBytes 留出头尾的说明。
	// 自己先裁到这个数，说明里的“给了多少”才是准的；交给 tool.Cap 去截，说明会被一起截掉。
	textBudget = tool.MaxResultBytes - 2<<10
	// namespaceAttr 是资源上装着命名空间的属性名，用来认出隐藏的命名空间（tool.Hidden）。
	namespaceAttr = "k8s.namespace.name"
)

// Config 是两个工具共用的配置。
type Config struct {
	// BaseURL 是 Tempo 的地址，例如 http://tempo.monitoring:3200。
	BaseURL string
	// HTTP 为 nil 时用 http.DefaultClient。
	HTTP *http.Client
	// Now 为 nil 时用 time.Now。相对时间（-15m）按它算。
	Now func() time.Time
	// Hidden 是对模型不存在的命名空间（故障注入工具），nil 时什么都不隐藏。见 tool.Hidden。
	Hidden *tool.Hidden
	// MaxInFlight 大于 0 时，这一组工具同时发往 Tempo 的请求不超过这个数，多出来的排队，最多等 QueueWait。
	// 0（serve、agent tool）不限。语义和 loki.Config 的一样：排队的时间不算进一次查询自己的时限（RequestTimeout）。
	MaxInFlight int
	// QueueWait 是排队最多等多久，等不到时返回一句说明（不是超时）。MaxInFlight 为 0 时不用。
	QueueWait time.Duration
	// RequestTimeout 是排到之后一次查询的时限，MaxInFlight 大于 0 时必须给（和 loop.Limits.ToolTimeout 一样的数）。
	RequestTimeout time.Duration
}

// New 返回 tempo_search 和 tempo_trace。两个工具共用一个 client，所以 MaxInFlight 是这一组合起来的上限。
func New(cfg Config) []tool.Tool {
	c := &client{base: strings.TrimRight(cfg.BaseURL, "/"), http: cfg.HTTP, now: cfg.Now, hidden: cfg.Hidden}
	if c.http == nil {
		c.http = http.DefaultClient
	}
	if c.now == nil {
		c.now = time.Now
	}
	if cfg.MaxInFlight > 0 {
		c.sem = make(chan struct{}, cfg.MaxInFlight)
		c.queueWait = max(cfg.QueueWait, 0)
		c.reqTimeout = cfg.RequestTimeout
		if c.reqTimeout <= 0 {
			c.reqTimeout = defaultRequestTimeout
		}
	}
	return []tool.Tool{&searchTool{c: c}, &traceTool{c: c}}
}

// client 建好之后只读（sem 本身是并发安全的），可以并发使用。
type client struct {
	base   string
	http   *http.Client
	now    func() time.Time
	hidden *tool.Hidden

	// sem 是在途请求的名额，nil 时不限（MaxInFlight 为 0）。
	sem        chan struct{}
	queueWait  time.Duration
	reqTimeout time.Duration
}

// timeout 是 tool.Timeouter 的实现：排队时外层的时限要包得住 requests 次“排队 + 一次请求”，
// 否则排得久的请求还没发出去就被循环按超时记了。不排队时返回 0，等于没声明，用循环的默认时限。
func (c *client) timeout(requests int) time.Duration {
	if c.sem == nil {
		return 0
	}
	return time.Duration(requests) * (c.queueWait + c.reqTimeout)
}

// Timeout 实现 tool.Timeouter。tempo_search 在 400 时用原查询重发一次，那一次重新排队、重新计时，所以按两次算。
func (t *searchTool) Timeout() time.Duration { return t.c.timeout(2) }

// Timeout 实现 tool.Timeouter，见 client.timeout。
func (t *traceTool) Timeout() time.Duration { return t.c.timeout(1) }

// acquire 排队取一个名额，返回归还名额的函数。等满 queueWait 没排到时返回“忙”：这次查询根本没发出去，
// 不是 Tempo 慢，所以不算超时，模型可以稍后原样重试。和 loki 包的 acquire 是同一段。
func (c *client) acquire(ctx context.Context) (release func(), err error) {
	release = func() { <-c.sem }
	// 先试一次不等的：queueWait 为 0 时下面的 select 可能在有名额的情况下先选中计时器。
	select {
	case c.sem <- struct{}{}:
		return release, nil
	default:
	}
	timer := time.NewTimer(c.queueWait)
	defer timer.Stop()
	select {
	case c.sem <- struct{}{}:
		return release, nil
	case <-timer.C:
		return nil, fmt.Errorf("the Tempo server is busy with other queries; this query was not run (waited %s for a free slot); try again in a moment", c.queueWait)
	case <-ctx.Done():
		return nil, transportError(ctx, ctx.Err())
	}
}

// statusError 是 Tempo 返回的非 2xx。tempo_search 要认出 400 来决定是否用原查询重发。
type statusError struct {
	code int
	text string // Tempo 的原话，压成一行、截过
}

func (e *statusError) Error() string {
	if e.code == http.StatusBadRequest {
		return fmt.Sprintf("the Tempo server rejected the request (HTTP 400): %s; fix the arguments and try again", e.text)
	}
	return fmt.Sprintf("the Tempo server returned HTTP %d: %s", e.code, e.text)
}

// get 发一次 GET，返回 2xx 的响应体。错误信息是写给模型看的：不带内部地址，带 Tempo 的原话。
// 排队时（sem 不为 nil）先排到名额，再给这一次请求单独设 reqTimeout 的时限，排队的时间不算在里面。
func (c *client) get(ctx context.Context, path string, params url.Values) ([]byte, error) {
	if c.sem != nil {
		release, err := c.acquire(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
		var cancel context.CancelFunc
		// 用 cause 区分“自己设的时限到了”和“外层的 ctx 到了”，见 transportError。
		ctx, cancel = context.WithTimeoutCause(ctx, c.reqTimeout, &tool.TimeoutError{After: c.reqTimeout})
		defer cancel()
	}
	u := c.base + path
	if len(params) > 0 {
		u += "?" + params.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, fmt.Errorf("build the request to Tempo: %w", err)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, transportError(ctx, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		text := oneLine(string(msg), maxErrorText)
		if text == "" {
			text = http.StatusText(resp.StatusCode)
		}
		return nil, &statusError{code: resp.StatusCode, text: text}
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, transportError(ctx, err)
	}
	if len(body) > maxBody {
		return nil, fmt.Errorf("the Tempo response is larger than %d MiB and was not read; narrow the query (a more selective TraceQL, a shorter range, a smaller limit)", maxBody>>20)
	}
	return body, nil
}

// transportError 把传输层的错误改写成给模型看的话。超时的情况保留 ctx 的错误，调用方能用 errors.Is 认出来；
// 其余的去掉带着内部地址的外层（*url.Error、*net.OpError）。和 loki 包的同名函数是同一段。
func transportError(ctx context.Context, err error) error {
	// 自己设的那次请求的时限（client.get）到了：带上 *tool.TimeoutError，循环按超时记、说明里写 After。
	if te, ok := errors.AsType[*tool.TimeoutError](context.Cause(ctx)); ok {
		return fmt.Errorf("the Tempo server did not answer in time; use a shorter range or a more selective query: %w", te)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("the Tempo server did not answer in time; use a shorter range or a more selective query: %w", ctxErr)
	}
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err
	}
	// *net.OpError 的文本里有对端的 IP 和端口，只留里面的原因（connection refused 之类）。
	if oe, ok := errors.AsType[*net.OpError](err); ok && oe.Err != nil {
		err = oe.Err
	}
	return fmt.Errorf("cannot reach the Tempo server: %w", err)
}

// oneLine 把多行文本压成一行并截到 maxBytes。
func oneLine(s string, maxBytes int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > maxBytes {
		lines, _ := tool.TrimLines([]string{s}, 1, maxBytes, false)
		s = lines[0]
	}
	return s
}

// flexInt 是 Tempo 响应里的整数：多半是字符串（"1796600684600999644"），有的是数字。
type flexInt int64

func (n *flexInt) UnmarshalJSON(b []byte) error {
	s := strings.Trim(string(b), `"`)
	if s == "" || s == "null" {
		*n = 0
		return nil
	}
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return fmt.Errorf("not an integer: %s", b)
	}
	*n = flexInt(v)
	return nil
}

// attr 是 OTLP 的一个属性。值只取用得到的几种，数组和键值表原样不展开。
type attr struct {
	Key   string `json:"key"`
	Value struct {
		StringValue *string  `json:"stringValue"`
		IntValue    *flexInt `json:"intValue"`
		// doubleValue 可能是数字，也可能是 "NaN" 这样的字符串，所以不解析，原样显示。
		DoubleValue jsontext.Value `json:"doubleValue"`
		BoolValue   *bool          `json:"boolValue"`
	} `json:"value"`
}

// attrValue 把属性值写成一段文本。没有认得的值时返回 ok 为假。
func attrValue(a attr) (string, bool) {
	v := a.Value
	switch {
	case v.StringValue != nil:
		return *v.StringValue, true
	case v.IntValue != nil:
		return strconv.FormatInt(int64(*v.IntValue), 10), true
	case len(v.DoubleValue) > 0:
		return strings.Trim(string(v.DoubleValue), `"`), true
	case v.BoolValue != nil:
		return strconv.FormatBool(*v.BoolValue), true
	}
	return "", false
}

// attrMap 把一组属性变成 名字 → 文本。
func attrMap(attrs []attr) map[string]string {
	m := make(map[string]string, len(attrs))
	for _, a := range attrs {
		if v, ok := attrValue(a); ok {
			m[a.Key] = v
		}
	}
	return m
}

// fmtDur 把纳秒写成毫秒：1ms 以上保留一位小数，以下保留两位，免得小的都成了 0.0ms。
func fmtDur(nanos int64) string {
	ms := float64(nanos) / 1e6
	if ms < 1 && ms > -1 {
		return strconv.FormatFloat(ms, 'f', 2, 64) + "ms"
	}
	return strconv.FormatFloat(ms, 'f', 1, 64) + "ms"
}

// fmtTime 写成精确到毫秒的 UTC 时间。
func fmtTime(unixNanos int64) string {
	return time.Unix(0, unixNanos).UTC().Format("2006-01-02T15:04:05.000Z")
}

// cut 把一个属性值截到 maxBytes 以内，换行压成空格（SQL 语句之类）。
func cut(s string, maxBytes int) string {
	if strings.ContainsAny(s, "\n\t\r") {
		s = strings.Join(strings.Fields(s), " ")
	}
	if len(s) <= maxBytes {
		return s
	}
	lines, _ := tool.TrimLines([]string{s}, 1, maxBytes, false)
	return lines[0]
}
