// Package openaicompat 是 retrieval.Embedder 的一种实现：调 OpenAI 格式的 /embeddings 接口。
// 现在用它调硅基流动上的 BAAI/bge-m3（设计文档 6b 检索第 9 节第 2 条）：Agent 在集群里，
// 够不着开发机上的 Ollama，查询时的向量要有一个集群里能调到的来源。
//
// 2026-11-30 实测（硅基流动，BAAI/bge-m3）：1024 维，输出已归一化；同一段文字和本机 Ollama 的
// bge-m3（F16）的余弦相似度是 0.9995 到 0.99996；3249 个 token 的一段照常返回（本机的上限是 2048）；
// 一次请求 40 段可以；单条查询约 0.2 秒。超过 8192 个 token 时它是报错还是截断没有试过，
// 现在的分块最长 1400 个 token 上下，到不了那里。
package openaicompat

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
)

// 默认的参数，和 ollama 包一致。生成向量是幂等的，所以可以重试。
const (
	DefaultBatchSize = 32
	DefaultTimeout   = 30 * time.Second
	DefaultRetries   = 3
	DefaultBackoff   = 200 * time.Millisecond
)

// maxBody 是响应体读取的上限，防止异常的响应把内存吃光。
const maxBody = 64 << 20

// statusError 是接口返回的非 2xx。
type statusError struct {
	code int
	body string
}

func (e *statusError) Error() string { return fmt.Sprintf("HTTP %d: %s", e.code, e.body) }

// Option 改 Client 的参数。
type Option func(*Client)

// WithHTTPClient 换掉 HTTP 客户端（测试用）。
func WithHTTPClient(c *http.Client) Option { return func(cl *Client) { cl.http = c } }

// WithBatchSize 设一次请求最多几段。
func WithBatchSize(n int) Option { return func(cl *Client) { cl.batch = n } }

// WithRetries 设失败后最多再试几次。
func WithRetries(n int) Option { return func(cl *Client) { cl.retries = n } }

// WithBackoff 设第一次重试前等待的基准时长，之后每次翻倍，带抖动。
func WithBackoff(d time.Duration) Option { return func(cl *Client) { cl.backoff = d } }

// Client 实现 retrieval.Embedder。可以并发调用。
type Client struct {
	base, key string
	provider  string
	name      string
	dim       int
	http      *http.Client
	batch     int
	timeout   time.Duration
	retries   int
	backoff   time.Duration
}

// New 返回一个 Client。baseURL 是到 /v1 为止的地址，provider 是供应商的名字（只用在 Model() 里），
// name 是模型名，dim 是它的维数。
//
// Model() 是“供应商:模型名”（siliconflow:BAAI/bge-m3）。线上的模型没有摘要可取，供应商换了权重
// 这边不会知道；所以它和本机 Ollama 的同名模型算两个模型，向量不混用，哪怕实测几乎一样。
func New(baseURL, apiKey, provider, name string, dim int, opts ...Option) (*Client, error) {
	if baseURL == "" || apiKey == "" || provider == "" || name == "" || dim <= 0 {
		return nil, errors.New("openaicompat: base URL, API key, provider, model and dimensions are all required")
	}
	c := &Client{
		base: strings.TrimRight(baseURL, "/"), key: apiKey, provider: provider, name: name, dim: dim,
		http: &http.Client{}, batch: DefaultBatchSize, timeout: DefaultTimeout,
		retries: DefaultRetries, backoff: DefaultBackoff,
	}
	for _, o := range opts {
		o(c)
	}
	if c.batch <= 0 || c.retries < 0 {
		return nil, fmt.Errorf("openaicompat: bad options batch=%d retries=%d", c.batch, c.retries)
	}
	return c, nil
}

// Model 实现 retrieval.Embedder。
func (c *Client) Model() string { return c.provider + ":" + c.name }

// Dim 实现 retrieval.Embedder。
func (c *Client) Dim() int { return c.dim }

// Embed 实现 retrieval.Embedder：按批量拆成几次请求，依次发出。
func (c *Client) Embed(ctx context.Context, texts []string) ([][]float32, error) {
	out := make([][]float32, 0, len(texts))
	for start := 0; start < len(texts); start += c.batch {
		end := min(start+c.batch, len(texts))
		vecs, err := c.embedBatch(ctx, texts[start:end])
		if err != nil {
			return nil, fmt.Errorf("%s: embed texts %d-%d: %w", c.provider, start, end-1, err)
		}
		out = append(out, vecs...)
	}
	return out, nil
}

func (c *Client) embedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	req, err := json.Marshal(struct {
		Model          string   `json:"model"`
		Input          []string `json:"input"`
		EncodingFormat string   `json:"encoding_format"`
	}{c.name, texts, "float"})
	if err != nil {
		return nil, fmt.Errorf("encode request: %w", err)
	}
	body, err := c.do(ctx, req)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("decode embeddings: %w", err)
	}
	if len(resp.Data) != len(texts) {
		return nil, fmt.Errorf("got %d embeddings for %d texts", len(resp.Data), len(texts))
	}
	// 按 index 放回去，不依赖返回的顺序。
	out := make([][]float32, len(texts))
	for _, d := range resp.Data {
		if d.Index < 0 || d.Index >= len(texts) || out[d.Index] != nil {
			return nil, fmt.Errorf("bad or duplicate index %d in response", d.Index)
		}
		if len(d.Embedding) != c.dim {
			return nil, fmt.Errorf("text %d: got %d dimensions, want %d", d.Index, len(d.Embedding), c.dim)
		}
		out[d.Index] = d.Embedding
	}
	return out, nil
}

// do 发一次请求。网络错误、5xx、429（限速）按带抖动的指数退避重试，最多 c.retries 次；
// 别的 4xx 不重试：密钥不对、请求不对，再发一次也一样。
func (c *Client) do(ctx context.Context, body []byte) ([]byte, error) {
	var last error
	for attempt := range c.retries + 1 {
		if attempt > 0 {
			if err := c.sleep(ctx, attempt); err != nil {
				return nil, fmt.Errorf("%w (last error: %w)", err, last)
			}
		}
		b, retry, err := c.once(ctx, body)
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

func (c *Client) once(ctx context.Context, body []byte) (_ []byte, retry bool, _ error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	// 地址来自配置，不是外部输入。
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/embeddings", bytes.NewReader(body)) //nolint:gosec // 见上
	if err != nil {
		return nil, false, fmt.Errorf("new request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.key)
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
		// 响应体里不会有密钥（它只在请求头里），但可能很长，截一下。
		msg := strings.TrimSpace(string(b))
		if len(msg) > 200 {
			msg = msg[:200]
		}
		retry := resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests
		return nil, retry, &statusError{code: resp.StatusCode, body: msg}
	}
	return b, false, nil
}

// sleep 在第 attempt 次重试前等待：基准乘 2 的 attempt-1 次方，取其一半加上随机的另一半。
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
