// Package loki 是查 Loki 的两个只读工具：loki_query（日志和日志上的指标查询）、loki_labels（标签名和标签值）。
//
// 直接用 net/http 调 Loki 的 HTTP API，不引入客户端库（设计 3.3）。裁剪规则见设计 3.4：
// 给模型的 Text 是裁过的纯文本，Raw 是 Loki 返回的原始 JSON。
package loki

import (
	"context"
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
	// maxBody 是读 Loki 响应体的上限。300 行日志远到不了这个数，超了多半是 matrix 的序列太多。
	maxBody = 8 << 20
	// maxErrorBody 是读出错响应体的上限，只用来把 Loki 的错误信息转给模型。
	maxErrorBody = 4 << 10
	// maxErrorText 是错误信息里引用 Loki 原话的上限。
	maxErrorText = 500
	// defaultRequestTimeout 是排队时没给 RequestTimeout 的兜底：和循环默认的工具时限同一个量级，
	// 不至于让排到的请求没有时限、一直占着名额。
	defaultRequestTimeout = 15 * time.Second
)

// Config 是两个工具共用的配置。
type Config struct {
	// BaseURL 是 Loki 的地址，例如 http://loki.monitoring:3100。
	BaseURL string
	// HTTP 为 nil 时用 http.DefaultClient。
	HTTP *http.Client
	// Now 为 nil 时用 time.Now。相对时间（-15m）按它算。
	Now func() time.Time
	// Hidden 是对模型不存在的命名空间（故障注入工具），nil 时什么都不隐藏。见 tool.Hidden。
	Hidden *tool.Hidden
	// MaxInFlight 大于 0 时，这一组工具同时发往 Loki 的请求不超过这个数，多出来的排队，最多等 QueueWait。
	// 0（serve、agent tool）不限：线上只有一次诊断在跑。评测里十几个参赛者共用一个 Loki，不排队的话
	// 超时率从 2% 涨到 14%（设计 6b 第 1 节第 6 条）。排队的时间不算进一次查询自己的时限（RequestTimeout）。
	MaxInFlight int
	// QueueWait 是排队最多等多久，等不到时返回一句说明（不是超时）。MaxInFlight 为 0 时不用。
	QueueWait time.Duration
	// RequestTimeout 是排到之后一次查询的时限，MaxInFlight 大于 0 时必须给（和 loop.Limits.ToolTimeout 一样的数）。
	RequestTimeout time.Duration
}

// New 返回 loki_query 和 loki_labels。两个工具共用一个 client，所以 MaxInFlight 是这一组合起来的上限。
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
	return []tool.Tool{&queryTool{c: c}, &labelsTool{c: c}}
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

// timeout 是 tool.Timeouter 的实现，两个工具共用：排队时外层的时限要包得住“排队 + 一次请求”，
// 否则排得久的请求还没发出去就被循环按超时记了。不排队时返回 0，等于没声明，用循环的默认时限。
func (c *client) timeout() time.Duration {
	if c.sem == nil {
		return 0
	}
	return c.queueWait + c.reqTimeout
}

// Timeout 实现 tool.Timeouter，见 client.timeout。
func (t *queryTool) Timeout() time.Duration { return t.c.timeout() }

// Timeout 实现 tool.Timeouter，见 client.timeout。
func (t *labelsTool) Timeout() time.Duration { return t.c.timeout() }

// acquire 排队取一个名额，返回归还名额的函数。等满 queueWait 没排到时返回“忙”：这次查询根本没发出去，
// 不是 Loki 慢，所以不算超时，模型可以稍后原样重试。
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
		return nil, fmt.Errorf("the Loki server is busy with other queries; this query was not run (waited %s for a free slot); try again in a moment, or narrow the query", c.queueWait)
	case <-ctx.Done():
		return nil, transportError(ctx, ctx.Err())
	}
}

// get 发一次 GET，返回 2xx 的响应体。错误信息是写给模型看的：不带内部地址，带 Loki 的原话。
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
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path+"?"+params.Encode(), nil)
	if err != nil {
		return nil, fmt.Errorf("build the request to Loki: %w", err)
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
		if resp.StatusCode == http.StatusBadRequest {
			return nil, fmt.Errorf("the Loki server rejected the request (HTTP 400): %s; fix the arguments or the LogQL and try again", text)
		}
		return nil, fmt.Errorf("the Loki server returned HTTP %d: %s", resp.StatusCode, text)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return nil, transportError(ctx, err)
	}
	if len(body) > maxBody {
		return nil, fmt.Errorf("the Loki response is larger than %d MiB and was not read; narrow the query (a more selective stream selector, a line filter, a shorter range, a smaller limit, or sum by (...) for metric queries)", maxBody>>20)
	}
	return body, nil
}

// transportError 把传输层的错误改写成给模型看的话。超时的情况保留 ctx 的错误，调用方能用 errors.Is 认出来；
// 其余的去掉带着内部地址的外层（*url.Error、*net.OpError）。
func transportError(ctx context.Context, err error) error {
	// 自己设的那次请求的时限（client.get）到了：带上 *tool.TimeoutError，循环按超时记、说明里写 After。
	if te, ok := errors.AsType[*tool.TimeoutError](context.Cause(ctx)); ok {
		return fmt.Errorf("the Loki server did not answer in time; use a shorter range or a more selective query: %w", te)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return fmt.Errorf("the Loki server did not answer in time; use a shorter range or a more selective query: %w", ctxErr)
	}
	if ue, ok := errors.AsType[*url.Error](err); ok {
		err = ue.Err
	}
	// *net.OpError 的文本里有对端的 IP 和端口，只留里面的原因（connection refused 之类）。
	if oe, ok := errors.AsType[*net.OpError](err); ok && oe.Err != nil {
		err = oe.Err
	}
	return fmt.Errorf("cannot reach the Loki server: %w", err)
}

// timeRange 解析 start、end 两个参数，返回 Loki 要的纳秒时间戳参数。
func timeRange(startArg, endArg, defStart string, now time.Time) (start, end time.Time, err error) {
	if startArg == "" {
		startArg = defStart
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

func setRange(params url.Values, start, end time.Time) {
	params.Set("start", strconv.FormatInt(start.UnixNano(), 10))
	params.Set("end", strconv.FormatInt(end.UnixNano(), 10))
}

func fmtRange(start, end time.Time) string {
	return start.UTC().Format(time.RFC3339) + " and " + end.UTC().Format(time.RFC3339)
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
