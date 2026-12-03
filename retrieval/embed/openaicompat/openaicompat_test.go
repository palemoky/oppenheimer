package openaicompat

import (
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const testKey = "sk-test-secret"

// serve 起一个假的 /embeddings：handler 返回状态码，200 时按 reverse 决定是否把 data 倒着放。
// 每段文字的向量是 [它的长度, 0]。
func serve(t *testing.T, status func(call int) int, reverse bool) (*Client, *atomic.Int64, *[]int) {
	t.Helper()
	var calls atomic.Int64
	var batches []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		if r.URL.Path != "/v1/embeddings" || r.Header.Get("Authorization") != "Bearer "+testKey {
			http.Error(w, "bad path or key", http.StatusUnauthorized)
			return
		}
		if code := status(n); code != http.StatusOK {
			http.Error(w, "upstream said no", code)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		var req struct {
			Model string   `json:"model"`
			Input []string `json:"input"`
		}
		if err := json.Unmarshal(raw, &req); err != nil || req.Model != "m" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		batches = append(batches, len(req.Input))
		items := make([]string, len(req.Input))
		for i, s := range req.Input {
			items[i] = fmt.Sprintf(`{"index":%d,"embedding":[%d,0]}`, i, len(s))
		}
		if reverse {
			for i, j := 0, len(items)-1; i < j; i, j = i+1, j-1 {
				items[i], items[j] = items[j], items[i]
			}
		}
		_, _ = io.WriteString(w, `{"data":[`+strings.Join(items, ",")+`]}`)
	}))
	t.Cleanup(srv.Close)
	c, err := New(srv.URL+"/v1", testKey, "fake", "m", 2, WithBatchSize(2), WithBackoff(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	return c, &calls, &batches
}

func ok(int) int { return http.StatusOK }

func TestEmbedBatchesAndRestoresOrder(t *testing.T) {
	c, _, batches := serve(t, ok, true)
	texts := []string{"a", "bb", "ccc", "dddd", "eeeee"}
	vecs, err := c.Embed(t.Context(), texts)
	if err != nil {
		t.Fatal(err)
	}
	for i, v := range vecs {
		if int(v[0]) != len(texts[i]) {
			t.Errorf("vector %d = %v, want first component %d", i, v, len(texts[i]))
		}
	}
	if got := fmt.Sprint(*batches); got != "[2 2 1]" {
		t.Errorf("batches = %s, want [2 2 1]", got)
	}
	if c.Model() != "fake:m" || c.Dim() != 2 {
		t.Errorf("Model() = %q, Dim() = %d", c.Model(), c.Dim())
	}
}

func TestRetriesServerErrorsAndRateLimits(t *testing.T) {
	for _, code := range []int{http.StatusBadGateway, http.StatusTooManyRequests} {
		c, calls, _ := serve(t, func(n int) int {
			if n <= 2 {
				return code
			}
			return http.StatusOK
		}, false)
		if _, err := c.Embed(t.Context(), []string{"a"}); err != nil {
			t.Fatalf("%d then OK: %v", code, err)
		}
		if calls.Load() != 3 {
			t.Errorf("%d: %d calls, want 3", code, calls.Load())
		}
	}
}

func TestGivesUpAfterRetries(t *testing.T) {
	c, calls, _ := serve(t, func(int) int { return http.StatusServiceUnavailable }, false)
	_, err := c.Embed(t.Context(), []string{"a"})
	if err == nil || !strings.Contains(err.Error(), "gave up after 4 attempts") {
		t.Fatalf("err = %v", err)
	}
	if calls.Load() != 4 {
		t.Errorf("%d calls, want 4", calls.Load())
	}
}

func TestClientErrorsAreNotRetriedAndDoNotLeakTheKey(t *testing.T) {
	c, calls, _ := serve(t, func(int) int { return http.StatusUnauthorized }, false)
	_, err := c.Embed(t.Context(), []string{"a"})
	if err == nil || !strings.Contains(err.Error(), "HTTP 401") {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(err.Error(), testKey) {
		t.Errorf("error leaks the API key: %v", err)
	}
	if calls.Load() != 1 {
		t.Errorf("%d calls, want 1", calls.Load())
	}
}

func TestRejectsWrongDimensions(t *testing.T) {
	c, _, _ := serve(t, ok, false)
	c.dim = 3
	if _, err := c.Embed(t.Context(), []string{"a"}); err == nil || !strings.Contains(err.Error(), "dimensions") {
		t.Fatalf("err = %v", err)
	}
}

func TestNewRequiresEverything(t *testing.T) {
	if _, err := New("http://x/v1", "", "p", "m", 2); err == nil {
		t.Error("New accepted an empty API key")
	}
}
