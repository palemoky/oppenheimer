// Package ollama 是 retrieval.Embedder 的一种实现：调本机 Ollama 的 /api/embed（设计文档 6b 检索 6.2 节）。
//
// 一个实测的坑：bge-m3 标称能吃 8192 个 token，Ollama 实际只给 2048，超出的部分默认悄悄截掉、不报错，
// 在请求里调大上下文也没有用。所以请求一律带 truncate: false，超长时 Ollama 返回 413，这里把它变成
// TooLongError 并指出是哪一段。宁可入库失败，也不要只有前半截的向量。
package ollama

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

// 默认的参数（设计 6.2 节）。生成向量是幂等的，所以可以重试。
const (
	DefaultBatchSize = 32
	DefaultTimeout   = 30 * time.Second
	DefaultRetries   = 3
	DefaultBackoff   = 200 * time.Millisecond
)

// maxBody 是响应体读取的上限：32 段 1024 维的向量是几百 KB，留足余量，防止异常的响应把内存吃光。
const maxBody = 64 << 20

// TooLongError 表示有一段文字超过了模型实际的上下文长度。
type TooLongError struct {
	// Index 是它在传给 Embed 的 texts 里的下标。
	Index int
	// Runes 是它的字符数，Prefix 是它的开头。
	Runes  int
	Prefix string
}

func (e *TooLongError) Error() string {
	return fmt.Sprintf("ollama: text %d (%d chars, starting %q) exceeds the model's context length; split it", e.Index, e.Runes, e.Prefix)
}

// statusError 是 Ollama 返回的非 2xx。
type statusError struct {
	code int
	body string
}

func (e *statusError) Error() string { return fmt.Sprintf("ollama: HTTP %d: %s", e.code, e.body) }

// Option 改 Client 的参数。
type Option func(*Client)

// WithHTTPClient 换掉 HTTP 客户端（测试用）。
func WithHTTPClient(c *http.Client) Option { return func(cl *Client) { cl.http = c } }

// WithBatchSize 设一次请求最多几段。
func WithBatchSize(n int) Option { return func(cl *Client) { cl.batch = n } }

// WithTimeout 设每一次请求的时限（每次重试各算各的）。
func WithTimeout(d time.Duration) Option { return func(cl *Client) { cl.timeout = d } }

// WithRetries 设失败后最多再试几次。
func WithRetries(n int) Option { return func(cl *Client) { cl.retries = n } }

// WithBackoff 设第一次重试前等待的基准时长，之后每次翻倍，带抖动。
func WithBackoff(d time.Duration) Option { return func(cl *Client) { cl.backoff = d } }

// Client 实现 retrieval.Embedder。可以并发调用。
type Client struct {
	base    string
	name    string
	model   string
	dim     int
	http    *http.Client
	batch   int
	timeout time.Duration
	retries int
	backoff time.Duration
}

// New 连上 baseURL 的 Ollama，取 name 这个模型的摘要和维数。
//
// Model() 是“名字@摘要的前 12 位”（bge-m3@de994c00338d）：同名的模型重新拉取之后摘要会变，
// 向量也就不能和原来的混用。
func New(ctx context.Context, baseURL, name string, opts ...Option) (*Client, error) {
	c := &Client{
		base: strings.TrimRight(baseURL, "/"), name: name,
		http: &http.Client{}, batch: DefaultBatchSize, timeout: DefaultTimeout,
		retries: DefaultRetries, backoff: DefaultBackoff,
	}
	for _, o := range opts {
		o(c)
	}
	if c.batch <= 0 || c.timeout <= 0 || c.retries < 0 {
		return nil, fmt.Errorf("ollama: bad options batch=%d timeout=%s retries=%d", c.batch, c.timeout, c.retries)
	}

	var tags struct {
		Models []struct {
			Name    string `json:"name"`
			Model   string `json:"model"`
			Digest  string `json:"digest"`
			Details struct {
				EmbeddingLength int `json:"embedding_length"`
			} `json:"details"`
		} `json:"models"`
	}
	body, err := c.do(ctx, http.MethodGet, "/api/tags", nil)
	if err != nil {
		return nil, fmt.Errorf("ollama: list models: %w", err)
	}
	if err := json.Unmarshal(body, &tags); err != nil {
		return nil, fmt.Errorf("ollama: decode model list: %w", err)
	}
	for _, m := range tags.Models {
		if m.Name != name && m.Name != name+":latest" && m.Model != name {
			continue
		}
		if len(m.Digest) < 12 {
			return nil, fmt.Errorf("ollama: model %s has digest %q", name, m.Digest)
		}
		c.model = name + "@" + m.Digest[:12]
		c.dim = m.Details.EmbeddingLength
		break
	}
	if c.model == "" {
		return nil, fmt.Errorf("ollama: model %s is not pulled", name)
	}
	if c.dim == 0 {
		// 老版本的 Ollama 在 /api/tags 里不报维数，嵌一段试试。
		vecs, err := c.embedBatch(ctx, []string{"dim"}, 0)
		if err != nil {
			return nil, fmt.Errorf("ollama: probe dimensions: %w", err)
		}
		c.dim = len(vecs[0])
	}
	return c, nil
}

// Model 实现 retrieval.Embedder。
func (c *Client) Model() string { return c.model }

// Dim 实现 retrieval.Embedder。
func (c *Client) Dim() int { return c.dim }

// Embed 实现 retrieval.Embedder：按批量拆成几次请求，依次发出。任何一段超长时返回 *TooLongError。
func (c *Client) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, 0, len(texts))
	for start := 0; start < len(texts); start += c.batch {
		end := min(start+c.batch, len(texts))
		vecs, err := c.embedBatch(ctx, texts[start:end], start)
		if err != nil {
			return nil, err
		}
		for i, v := range vecs {
			if c.dim != 0 && len(v) != c.dim {
				return nil, fmt.Errorf("ollama: text %d: got %d dimensions, want %d", start+i, len(v), c.dim)
			}
		}
		out = append(out, vecs...)
	}
	return out, nil
}

// embedBatch 发一次请求。offset 是 texts[0] 在调用方的 texts 里的下标，报错时用。
func (c *Client) embedBatch(ctx context.Context, texts []string, offset int) ([][]float32, error) {
	req, err := json.Marshal(struct {
		Model    string   `json:"model"`
		Input    []string `json:"input"`
		Truncate bool     `json:"truncate"`
	}{c.name, texts, false})
	if err != nil {
		return nil, fmt.Errorf("ollama: encode request: %w", err)
	}
	body, err := c.do(ctx, http.MethodPost, "/api/embed", req)
	if se, ok := errors.AsType[*statusError](err); ok && se.code == http.StatusRequestEntityTooLarge {
		return nil, c.findTooLong(ctx, texts, offset)
	}
	if err != nil {
		return nil, fmt.Errorf("ollama: embed texts %d-%d: %w", offset, offset+len(texts)-1, err)
	}
	var resp struct {
		Embeddings [][]float32 `json:"embeddings"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("ollama: decode embeddings: %w", err)
	}
	if len(resp.Embeddings) != len(texts) {
		return nil, fmt.Errorf("ollama: got %d embeddings for %d texts", len(resp.Embeddings), len(texts))
	}
	return resp.Embeddings, nil
}

// findTooLong 在一批返回 413 之后找出是哪一段：Ollama 只说这一批里有超长的，不说是哪一段。
// 逐段再发一次（只在出错的路上走，生成向量是幂等的），第一段 413 的就是它。
func (c *Client) findTooLong(ctx context.Context, texts []string, offset int) error {
	tooLong := func(i int) error {
		prefix := texts[i]
		if r := []rune(prefix); len(r) > 40 {
			prefix = string(r[:40])
		}
		return &TooLongError{Index: offset + i, Runes: utf8.RuneCountInString(texts[i]), Prefix: prefix}
	}
	if len(texts) == 1 {
		return tooLong(0)
	}
	for i := range texts {
		_, err := c.embedBatch(ctx, texts[i:i+1], offset+i)
		if te, ok := errors.AsType[*TooLongError](err); ok {
			return te
		}
		if err != nil {
			return err
		}
	}
	// 逐段都成功了：多半是整批加起来超了某个上限。照实说。
	return fmt.Errorf("ollama: texts %d-%d: HTTP 413 for the batch but not for any single text", offset, offset+len(texts)-1)
}

// do 发一个请求，网络错误和 5xx 按带抖动的指数退避重试，最多 c.retries 次。每次请求有自己的时限。
// 4xx 不重试：请求本身不对，再发一次也一样。
func (c *Client) do(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	var last error
	for attempt := range c.retries + 1 {
		if attempt > 0 {
			if err := c.sleep(ctx, attempt); err != nil {
				return nil, fmt.Errorf("%w (last error: %w)", err, last)
			}
		}
		b, retry, err := c.once(ctx, method, path, body)
		if err == nil {
			return b, nil
		}
		if !retry || ctx.Err() != nil {
			return nil, err
		}
		last = err
	}
	return nil, fmt.Errorf("gave up after %d attempts: %w", c.retries+1, last)
}

func (c *Client) once(ctx context.Context, method, path string, body []byte) (_ []byte, retry bool, _ error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var rd io.Reader
	if body != nil {
		rd = bytes.NewReader(body)
	}
	// 地址来自配置（OLLAMA_URL），不是外部输入。
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd) //nolint:gosec // 见上
	if err != nil {
		return nil, false, fmt.Errorf("new request: %w", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req) //nolint:gosec // 同上
	if err != nil {
		return nil, true, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return nil, true, fmt.Errorf("read response: %w", err)
	}
	if resp.StatusCode/100 != 2 {
		msg := strings.TrimSpace(string(b))
		if len(msg) > 200 {
			msg = msg[:200]
		}
		return nil, resp.StatusCode >= 500, &statusError{code: resp.StatusCode, body: msg}
	}
	return b, false, nil
}

// sleep 在第 attempt 次重试前等待：基准乘 2 的 attempt-1 次方，取其一半加上随机的另一半。
// 抖动是为了几个并发的调用者不要在同一时刻一起重试。
func (c *Client) sleep(ctx context.Context, attempt int) error {
	d := c.backoff << (attempt - 1)
	if d > 0 {
		d = d/2 + rand.N(d/2+1) //nolint:gosec // 抖动不需要密码学的随机数
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
