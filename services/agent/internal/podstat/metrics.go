package podstat

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Origin 的两个值（设计第 4 节）。
const (
	OriginEntrypoint = "entrypoint"
	OriginOther      = "other"
)

// scanTimeout 是一次扫描的上限。平时 0.03 秒，到这么久一定是 /proc 出了问题。
const scanTimeout = 10 * time.Second

// Exporter 在每次被抓的时候扫一遍，输出 Prometheus 的文本格式。
type Exporter struct {
	scanner *Scanner
	node    string
	logger  *slog.Logger

	readErrors atomic.Uint64 // 从启动算起，给 podstat_read_errors_total

	mu       sync.Mutex
	inflight *scrape
}

// scrape 是一次进行中的扫描。同时来的抓取等同一次，不各扫一遍。
type scrape struct {
	done chan struct{}
	body []byte
	err  error
}

// NewExporter 建 Exporter。node 是本节点的名字，写进每条序列的 node 标签。
func NewExporter(scanner *Scanner, node string, logger *slog.Logger) *Exporter {
	return &Exporter{scanner: scanner, node: node, logger: logger}
}

// ServeHTTP 输出 /metrics。
func (e *Exporter) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := e.collect(r.Context())
	if err != nil {
		// 抓取方先断开（超时）的不记：扫描本身还在进行，结果留给一起等的请求。
		if r.Context().Err() == nil {
			e.logger.ErrorContext(r.Context(), "scan failed", "error", err)
		}
		http.Error(w, "scan failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write(body)
}

func (e *Exporter) collect(ctx context.Context) ([]byte, error) {
	e.mu.Lock()
	s := e.inflight
	if s == nil {
		s = &scrape{done: make(chan struct{})}
		e.inflight = s
		// 扫描不跟第一个请求一起取消：它断开时，等着同一次的别的请求还要结果。
		scanCtx := context.WithoutCancel(ctx)
		go func() {
			s.body, s.err = e.render(scanCtx)
			e.mu.Lock()
			e.inflight = nil
			e.mu.Unlock()
			close(s.done)
		}()
	}
	e.mu.Unlock()
	select {
	case <-s.done:
		return s.body, s.err
	case <-ctx.Done():
		return nil, fmt.Errorf("wait for scan: %w", ctx.Err())
	}
}

func (e *Exporter) render(ctx context.Context) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, scanTimeout)
	defer cancel()
	res, err := e.scanner.Scan(ctx)
	if err != nil {
		return nil, err
	}
	errs := e.readErrors.Add(res.ReadErrors)
	if res.ReadErrors > 0 {
		e.logger.WarnContext(ctx, "some processes could not be read", "errors", res.ReadErrors)
	}
	return Format(res, e.node, errs), nil
}

// Format 把一次扫描写成文本格式。readErrors 是累计的读错次数。
func Format(res Result, node string, readErrors uint64) []byte {
	var b bytes.Buffer
	tcp := []struct {
		name, help string
		value      func(PodTCP) uint64
	}{
		{
			"podstat_tcp_out_segs_total", "TCP segments sent from the pod's network namespace (OutSegs).",
			func(t PodTCP) uint64 { return t.OutSegs },
		},
		{
			"podstat_tcp_retrans_segs_total", "TCP segments retransmitted from the pod's network namespace (RetransSegs).",
			func(t PodTCP) uint64 { return t.RetransSegs },
		},
		{
			"podstat_tcp_timeouts_total", "TCP retransmission timeouts in the pod's network namespace (TCPTimeouts).",
			func(t PodTCP) uint64 { return t.Timeouts },
		},
	}
	for _, m := range tcp {
		header(&b, m.name, "counter", m.help)
		for _, t := range res.TCP {
			sample(&b, m.name, strconv.FormatUint(m.value(t), 10), "namespace", t.Namespace, "pod", t.Pod, "node", node)
		}
	}

	const mem = "podstat_container_memory_anon_bytes"
	header(&b, mem, "gauge", "Sum of RssAnon of the container's processes; origin=entrypoint is PID 1 and its descendants, other is the rest.")
	for _, m := range res.Memory {
		for _, o := range []struct {
			origin string
			v      uint64
		}{{OriginEntrypoint, m.Entrypoint}, {OriginOther, m.Other}} {
			sample(&b, mem, strconv.FormatUint(o.v, 10),
				"namespace", m.Namespace, "pod", m.Pod, "node", node, "container", m.Container, "origin", o.origin)
		}
	}

	header(&b, "podstat_scan_processes", "gauge", "Processes in pod containers read by the last scan.")
	sample(&b, "podstat_scan_processes", strconv.Itoa(res.Processes))
	header(&b, "podstat_scan_unmatched_processes", "gauge", "Processes skipped by the last scan because their pod is not in the cache yet.")
	sample(&b, "podstat_scan_unmatched_processes", strconv.Itoa(res.Unmatched))
	header(&b, "podstat_scan_duration_seconds", "gauge", "Duration of the last scan.")
	sample(&b, "podstat_scan_duration_seconds", strconv.FormatFloat(res.Duration.Seconds(), 'g', -1, 64))
	header(&b, "podstat_read_errors_total", "counter", "Reads under /proc that failed for a reason other than the process exiting.")
	sample(&b, "podstat_read_errors_total", strconv.FormatUint(readErrors, 10))
	return b.Bytes()
}

func header(b *bytes.Buffer, name, typ, help string) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

// sample 写一行。labels 是成对的名字和值。
func sample(b *bytes.Buffer, name, value string, labels ...string) {
	b.WriteString(name)
	if len(labels) > 0 {
		b.WriteByte('{')
		for i := 0; i+1 < len(labels); i += 2 {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(labels[i])
			b.WriteString(`="`)
			b.WriteString(labelEscaper.Replace(labels[i+1]))
			b.WriteByte('"')
		}
		b.WriteByte('}')
	}
	b.WriteByte(' ')
	b.WriteString(value)
	b.WriteByte('\n')
}

var labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
