package ollama

import (
	"context"
	"encoding/json/v2"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const digest = "de994c00338d1cfe8413b10e1fd8649de2bdaa961c2c267b21c470a01a25bbc9"

// server 是一个假的 Ollama。embed 返回的向量第一维是这段文字在请求里的长度，第二维是它的字节数，
// 测试用它核对次序。fail 决定第 n 次 embed 请求（从 1 起）返回什么状态码，0 是正常。
type server struct {
	*httptest.Server
	calls   atomic.Int64
	mu      sync.Mutex
	batches []int
	fail    func(n int64, input []string) int
	delay   func(n int64) time.Duration
	dim     int // tags 里报的维数，0 是不报
}

func newServer(t *testing.T) *server {
	s := &server{dim: 4}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/tags":
			_ = json.MarshalWrite(w, map[string]any{"models": []map[string]any{
				{"name": "other:latest", "model": "other:latest", "digest": strings.Repeat("0", 64)},
				{"name": "bge-m3:latest", "model": "bge-m3:latest", "digest": digest, "details": map[string]any{"embedding_length": s.dim}},
			}})
		case "/api/embed":
			n := s.calls.Add(1)
			var req struct {
				Model    string   `json:"model"`
				Input    []string `json:"input"`
				Truncate *bool    `json:"truncate"`
			}
			if err := json.UnmarshalRead(r.Body, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if req.Model != "bge-m3" || req.Truncate == nil || *req.Truncate {
				http.Error(w, "bad request", http.StatusBadRequest)
				return
			}
			if s.delay != nil {
				select {
				case <-time.After(s.delay(n)):
				case <-r.Context().Done():
					return
				}
			}
			s.mu.Lock()
			s.batches = append(s.batches, len(req.Input))
			s.mu.Unlock()
			if s.fail != nil {
				if code := s.fail(n, req.Input); code != 0 {
					w.WriteHeader(code)
					_, _ = w.Write([]byte(`{"error":"the input length exceeds the context length"}`))
					return
				}
			}
			for _, in := range req.Input {
				if strings.Contains(in, "LONG") {
					w.WriteHeader(http.StatusRequestEntityTooLarge)
					_, _ = w.Write([]byte(`{"error":"the input length exceeds the context length"}`))
					return
				}
			}
			out := make([][]float32, len(req.Input))
			for i, in := range req.Input {
				dim := max(s.dim, 2)
				out[i] = make([]float32, dim)
				out[i][0] = float32(len(req.Input))
				out[i][1] = float32(len(in))
			}
			_ = json.MarshalWrite(w, map[string]any{"embeddings": out, "prompt_eval_count": 1})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func newClient(t *testing.T, s *server, opts ...Option) *Client {
	t.Helper()
	opts = append([]Option{WithBackoff(time.Millisecond)}, opts...)
	c, err := New(t.Context(), s.URL, "bge-m3", opts...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func texts(n int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = strings.Repeat("x", i+1)
	}
	return out
}

func TestEmbed(t *testing.T) {
	s := newServer(t)
	c := newClient(t, s)
	if c.Model() != "bge-m3@de994c00338d" || c.Dim() != 4 {
		t.Errorf("model %s dim %d", c.Model(), c.Dim())
	}
	vecs, err := c.Embed(t.Context(), []string{"a", "bb"})
	if err != nil {
		t.Fatal(err)
	}
	if len(vecs) != 2 || vecs[0][1] != 1 || vecs[1][1] != 2 {
		t.Errorf("vecs = %v", vecs)
	}
	if vecs, err := c.Embed(t.Context(), nil); err != nil || len(vecs) != 0 {
		t.Errorf("empty: %v %v", vecs, err)
	}
}

func TestEmbedSplitsBatches(t *testing.T) {
	s := newServer(t)
	c := newClient(t, s)
	vecs, err := c.Embed(t.Context(), texts(70))
	if err != nil {
		t.Fatal(err)
	}
	if got := s.batches; len(got) != 3 || got[0] != 32 || got[1] != 32 || got[2] != 6 {
		t.Errorf("batches = %v", got)
	}
	for i, v := range vecs {
		if int(v[1]) != i+1 {
			t.Fatalf("vector %d is for text of length %v", i, v[1])
		}
	}
}

func TestEmbedTooLong(t *testing.T) {
	s := newServer(t)
	c := newClient(t, s, WithBatchSize(2))
	in := texts(5)
	in[3] = "LONG " + strings.Repeat("长", 60)
	_, err := c.Embed(t.Context(), in)
	te, ok := errors.AsType[*TooLongError](err)
	if !ok {
		t.Fatalf("err = %v", err)
	}
	if te.Index != 3 || te.Runes != 65 || !strings.HasPrefix(te.Prefix, "LONG ") || len([]rune(te.Prefix)) != 40 {
		t.Errorf("err = %+v", te)
	}
	if !strings.Contains(err.Error(), "text 3") {
		t.Errorf("message = %s", err)
	}
	// 413 不重试：第一批 1 次，第二批 1 次加逐段找的 2 次。
	if n := s.calls.Load(); n != 4 {
		t.Errorf("calls = %d, want 4", n)
	}
}

func TestEmbedRetries5xx(t *testing.T) {
	s := newServer(t)
	s.fail = func(n int64, _ []string) int {
		if n <= 2 {
			return http.StatusServiceUnavailable
		}
		return 0
	}
	c := newClient(t, s)
	if _, err := c.Embed(t.Context(), []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if n := s.calls.Load(); n != 3 {
		t.Errorf("calls = %d, want 3", n)
	}
}

func TestEmbedGivesUp(t *testing.T) {
	s := newServer(t)
	s.fail = func(int64, []string) int { return http.StatusInternalServerError }
	c := newClient(t, s)
	_, err := c.Embed(t.Context(), []string{"a"})
	if err == nil || !strings.Contains(err.Error(), "gave up after 4 attempts") || !strings.Contains(err.Error(), "HTTP 500") {
		t.Errorf("err = %v", err)
	}
	if n := s.calls.Load(); n != 4 {
		t.Errorf("calls = %d, want 4", n)
	}
}

func TestEmbedDoesNotRetry4xx(t *testing.T) {
	s := newServer(t)
	s.fail = func(int64, []string) int { return http.StatusBadRequest }
	c := newClient(t, s)
	if _, err := c.Embed(t.Context(), []string{"a"}); err == nil {
		t.Error("no error")
	}
	if n := s.calls.Load(); n != 1 {
		t.Errorf("calls = %d, want 1", n)
	}
}

func TestEmbedRetriesTimeouts(t *testing.T) {
	s := newServer(t)
	s.delay = func(n int64) time.Duration {
		if n == 1 {
			return time.Second
		}
		return 0
	}
	c := newClient(t, s, WithTimeout(100*time.Millisecond))
	if _, err := c.Embed(t.Context(), []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if n := s.calls.Load(); n != 2 {
		t.Errorf("calls = %d, want 2", n)
	}
}

func TestEmbedStopsWhenCallerCancels(t *testing.T) {
	s := newServer(t)
	s.fail = func(int64, []string) int { return http.StatusBadGateway }
	c := newClient(t, s, WithBackoff(time.Hour))
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := c.Embed(ctx, []string{"a"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v", err)
	}
}

func TestNewErrors(t *testing.T) {
	s := newServer(t)
	if _, err := New(t.Context(), s.URL, "missing"); err == nil || !strings.Contains(err.Error(), "not pulled") {
		t.Errorf("missing model: %v", err)
	}
	if _, err := New(t.Context(), s.URL, "bge-m3", WithBatchSize(0)); err == nil {
		t.Error("batch 0")
	}
	// 不报维数时嵌一段试出来。
	s.dim = 0
	c := newClient(t, s)
	if c.Dim() != 2 {
		t.Errorf("probed dim = %d", c.Dim())
	}
}

func TestConcurrentEmbed(t *testing.T) {
	s := newServer(t)
	c := newClient(t, s, WithBatchSize(3))
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			vecs, err := c.Embed(t.Context(), texts(i+5))
			if err != nil || len(vecs) != i+5 {
				t.Errorf("embed: %d vectors, %v", len(vecs), err)
			}
		})
	}
	wg.Wait()
}

// 对着真的 Ollama：OPPENHEIMER_TEST_OLLAMA_URL 指向它（例如 http://localhost:11434），没设时跳过。
// CI 上没有 Ollama，这条在 CI 里也只是跳过，不算失败。
func TestRealOllama(t *testing.T) {
	base := os.Getenv("OPPENHEIMER_TEST_OLLAMA_URL")
	if base == "" {
		t.Skip("OPPENHEIMER_TEST_OLLAMA_URL is not set")
	}
	c, err := New(t.Context(), base, "bge-m3")
	if err != nil {
		t.Fatal(err)
	}
	if c.Dim() != 1024 || !strings.HasPrefix(c.Model(), "bge-m3@") {
		t.Errorf("model %s dim %d", c.Model(), c.Dim())
	}
	vecs, err := c.Embed(t.Context(), []string{"MySQL 连接数顶满", "数据库连接数接近上限", "今天天气很好"})
	if err != nil {
		t.Fatal(err)
	}
	cos := func(a, b []float32) float64 {
		var s float64
		for i := range a {
			s += float64(a[i]) * float64(b[i])
		}
		return s
	}
	var norm float64
	for _, x := range vecs[0] {
		norm += float64(x) * float64(x)
	}
	if math.Abs(norm-1) > 1e-3 {
		t.Errorf("not normalized: |v|^2 = %v", norm)
	}
	if cos(vecs[0], vecs[1]) <= cos(vecs[0], vecs[2]) {
		t.Errorf("similar texts are not closer: %v vs %v", cos(vecs[0], vecs[1]), cos(vecs[0], vecs[2]))
	}
	// 超过 2048 个 token 的一段：要报 TooLongError，而不是悄悄截断。
	long := strings.Repeat("连接数顶满 max_user_connections 1203 ", 400)
	_, err = c.Embed(t.Context(), []string{"短的", long})
	if te, ok := errors.AsType[*TooLongError](err); !ok || te.Index != 1 {
		t.Errorf("long text: %v (%d chars)", err, len([]rune(long)))
	}
	t.Logf("long text of %s chars rejected", strconv.Itoa(len([]rune(long))))
}
