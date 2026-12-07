package brief

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool/prom"
)

// sigLabel 是查询里用 label_replace 加上的标签，标出这条序列是哪个信号。
// 一条查询用 or 把几个信号拼在一起：查询数少（整份概况十来条），而且一个时刻的值来自同一次求值。
const sigLabel = "sig"

// 对比的时刻。
const (
	ago30m = 30 * time.Minute
	ago3h  = 3 * time.Hour
)

// promEnv 是各节共用的 Prometheus 连接，建好之后只读。
type promEnv struct {
	cfg prom.Config
}

// sig 是拼进一条查询的一个信号。
type sig struct {
	name string
	expr string
}

// union 把几个信号拼成一条查询：每个信号用 label_replace 加上 sig 标签，再 or 起来。
// 各信号的 sig 标签不同，or 不会因为标签相同而丢掉后面的序列。
func union(sigs ...sig) string {
	parts := make([]string, len(sigs))
	for i, s := range sigs {
		parts[i] = fmt.Sprintf(`label_replace(%s, %q, %q, "", "")`, s.expr, sigLabel, s.name)
	}
	return strings.Join(parts, "\n or ")
}

// snapshot 是一条查询在一个时刻的结果：sig → 行的键 → 值。err 不为 nil 时这一列没查到。
type snapshot struct {
	vals map[string]map[string]float64
	// labels 是每一格那条序列的标签，给要从标签里取值的列（比如 Redis 的角色）。
	labels map[string]map[string]map[string]string
	raw    []byte
	err    error
}

// query 在 times 的每个时刻各做一次同样的查询，并发发出。key 从一条序列的标签算出它属于哪一行。
func (p *promEnv) query(ctx context.Context, expr string, times []time.Time, key func(map[string]string) string) []snapshot {
	out := make([]snapshot, len(times))
	var wg sync.WaitGroup
	for i, at := range times {
		wg.Go(func() {
			v, err := prom.QueryVector(ctx, p.cfg, expr, at)
			if err != nil {
				out[i] = snapshot{err: err}
				return
			}
			s := snapshot{vals: map[string]map[string]float64{}, labels: map[string]map[string]map[string]string{}, raw: v.Raw}
			for _, smp := range v.Samples {
				name := smp.Labels[sigLabel]
				if s.vals[name] == nil {
					s.vals[name] = map[string]float64{}
					s.labels[name] = map[string]map[string]string{}
				}
				k := key(smp.Labels)
				s.vals[name][k] = smp.Value
				s.labels[name][k] = smp.Labels
			}
			out[i] = s
		})
	}
	wg.Wait()
	return out
}

// cell 是表里的一格。
type cell struct {
	v      float64
	ok     bool // 有这条序列
	failed bool // 这一列的查询失败了
}

// get 取一格。查询失败的列是 failed，查到了但没有这条序列的是 !ok。
func (s snapshot) get(sig, key string) cell {
	if s.err != nil {
		return cell{failed: true}
	}
	v, ok := s.vals[sig][key]
	return cell{v: v, ok: ok && !math.IsNaN(v)}
}

// keys 返回某个信号下所有行的键。
func (s snapshot) keys(sigs ...string) []string {
	var out []string
	for _, name := range sigs {
		for k := range s.vals[name] {
			out = append(out, k)
		}
	}
	return out
}

// cells 取同一格在各个时刻的值。
func cells(ss []snapshot, sig, key string) []cell {
	out := make([]cell, len(ss))
	for i, s := range ss {
		out[i] = s.get(sig, key)
	}
	return out
}

// joinRaw 把几次查询的原始响应拼在一起，每段前面写一行它是哪次查询，供事后核对。
func joinRaw(parts ...rawPart) []byte {
	var b bytes.Buffer
	for _, p := range parts {
		if p.body == nil {
			continue
		}
		fmt.Fprintf(&b, "# %s\n", p.label)
		b.Write(p.body)
		b.WriteString("\n")
	}
	return b.Bytes()
}

type rawPart struct {
	label string
	body  []byte
}

func snapshotsRaw(name string, ss []snapshot, times []time.Time) []rawPart {
	out := make([]rawPart, len(ss))
	for i, s := range ss {
		out[i] = rawPart{label: fmt.Sprintf("%s at %s", name, times[i].UTC().Format(time.RFC3339)), body: s.raw}
	}
	return out
}

// allFailed 报告几组查询是不是全都失败了，并返回第一个错误的说明。
func allFailed(groups ...[]snapshot) (bool, string) {
	var first error
	for _, g := range groups {
		for _, s := range g {
			if s.err == nil {
				return false, ""
			}
			if first == nil {
				first = s.err
			}
		}
	}
	return true, errText(first)
}

// errText 是给模型看的失败原因。prom 包的错误本来就不带内部地址；超时单独写短一点。
func errText(err error) string {
	switch {
	case err == nil:
		return "unknown error"
	case errors.Is(err, context.DeadlineExceeded):
		return "Prometheus did not answer within the overview's time limit"
	case errors.Is(err, context.Canceled):
		return "the request was canceled"
	}
	// prom 包去掉了 url.Error 里的地址，但连不上时下面的 net.OpError 里还有 IP 和端口、DNS 错误里有主机名。
	if _, ok := errors.AsType[*net.DNSError](err); ok {
		return "cannot reach Prometheus: name resolution failed"
	}
	if op, ok := errors.AsType[*net.OpError](err); ok {
		return "cannot reach Prometheus: " + op.Op + ": " + op.Err.Error()
	}
	return err.Error()
}

// failedColumns 列出没查到的列，写在表下面：缺的格子写成“?”，这里说明为什么。
func failedColumns(b *strings.Builder, what string, ss []snapshot, names []string) {
	for i, s := range ss {
		if s.err != nil {
			fmt.Fprintf(b, "? %s %s: not retrieved (%s)\n", what, names[i], errText(s.err))
		}
	}
}

// ---- 数字的写法 ----

// sig3 保留 3 位有效数字；整数部分不太大时写成普通小数。
func sig3(v float64) string {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return "-"
	}
	r, _ := strconv.ParseFloat(strconv.FormatFloat(v, 'g', 3, 64), 64)
	if a := math.Abs(r); a == 0 || (a >= 0.001 && a < 1e9) {
		return strconv.FormatFloat(r, 'f', -1, 64)
	}
	return strconv.FormatFloat(r, 'g', -1, 64)
}

func fmtMs(seconds float64) string { return sig3(seconds * 1000) }
func fmtMiB(bytes float64) string  { return sig3(bytes / (1 << 20)) }
func fmtMilli(cores float64) string {
	return sig3(cores * 1000)
}
func fmtInt(v float64) string { return strconv.FormatFloat(math.Round(v), 'f', 0, 64) }

// fmtPct 写比例：0 写成 0%，很小的写到 3 位有效数字。
func fmtPct(ratio float64) string {
	if ratio == 0 {
		return "0%"
	}
	return sig3(ratio*100) + "%"
}

// fmtCells 把同一格在各个时刻的值写成 a|b|c。“?”是查询失败，“-”是那个时刻没有数据。
func fmtCells(cs []cell, f func(float64) string) string {
	parts := make([]string, len(cs))
	for i, c := range cs {
		switch {
		case c.failed:
			parts[i] = "?"
		case !c.ok:
			parts[i] = "-"
		default:
			parts[i] = f(c.v)
		}
	}
	return strings.Join(parts, "|")
}

// change 是一组值相对最早的那个有值的时刻变了多少（相对变化，过去为 0 时用一个小的底），截断时按它排。
// 现在没有值、过去有（或者反过来）算一次大变化。
func change(cs []cell) float64 {
	if len(cs) == 0 {
		return 0
	}
	now := cs[0]
	best := 0.0
	for _, past := range cs[1:] {
		if past.failed || now.failed {
			continue
		}
		switch {
		case now.ok && past.ok:
			base := math.Max(math.Abs(past.v), 1e-3)
			best = math.Max(best, math.Abs(now.v-past.v)/base)
		case now.ok != past.ok:
			best = math.Max(best, 1)
		}
	}
	return best
}
