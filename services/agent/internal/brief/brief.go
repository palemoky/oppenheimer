// Package brief 在一次诊断的第一轮之前查一遍系统的概况：在响的告警、各服务的黄金信号和几个时刻的对比、
// 中间件的几个数、最近的变更、用到的指标名。结果按节交给循环（loop.Runner.Brief），每一节是一个可以引用的步骤。
//
// 设计见 docs/design/6b-agent-iteration.md 第 2 节第 6 项。只用已有的指标和 Kubernetes 的列表，不为它加新的查询对象；
// 查什么按“每个服务都有的信号”定，不按哪个故障场景需要什么定（设计第 4 节）。
package brief

import (
	"cmp"
	"context"
	"time"

	"k8s.io/client-go/kubernetes"

	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool/prom"
)

// DefaultTimeout 是查完整份概况的总时限。
const DefaultTimeout = 8 * time.Second

// lateGrace 是总时限到了之后再等各节收尾的时间。查询都带着同一个 ctx，到时会一起返回，
// 各节拿到“部分查到”的结果排版只要几微秒；等这一小会儿是为了出“缺几列”而不是整节没查到。
// 超过它还没回的节（比如某个不看 ctx 的调用卡住了）写成没查到，不拖住整次诊断。
const lateGrace = 250 * time.Millisecond

// maxSectionBytes 是每一节 Text 的目标上限：五节加起来十几 KB，在第一轮的上下文里不喧宾夺主。
const maxSectionBytes = 3000

// Config 是概况的配置。
type Config struct {
	// Prom 是 Prometheus 的连接（地址、HTTP 客户端、隐藏的命名空间），和 prom_* 工具用的是同一份。
	Prom prom.Config
	// Kube 为 nil 时不出“最近的变更”那一节。隐藏的命名空间按 Prom.Hidden。
	Kube kubernetes.Interface
	// Namespace 是业务服务所在的命名空间。
	Namespace string
	// PodStat 为真时多一节：podstat 采集的 TCP 重传和容器里不是服务自己的内存。集群里部署了 podstat 才打开。
	PodStat bool
	// Timeout 为 0 时用 DefaultTimeout。到时还没查完的节写成没查到。
	Timeout time.Duration
	// Now 为 nil 时用 time.Now。
	Now func() time.Time
}

// sectionFunc 查一节并排版。now 是这次概况的“现在”，各节用同一个，对比的时刻才对得齐。
type sectionFunc func(ctx context.Context, now time.Time) loop.BriefSection

// New 返回查概况的函数，建好之后只读，可以并发调用（评测里十几个参赛者同时开始）。
func New(cfg Config) func(ctx context.Context) []loop.BriefSection {
	timeout := cmp.Or(cfg.Timeout, DefaultTimeout)
	clock := cfg.Now
	if clock == nil {
		clock = time.Now
	}
	ns := cmp.Or(cfg.Namespace, "oppenheimer")
	p := &promEnv{cfg: cfg.Prom}

	type def struct {
		title string
		run   sectionFunc
	}
	defs := []def{
		{titleAlerts, func(ctx context.Context, now time.Time) loop.BriefSection { return alertsSection(ctx, cfg.Prom, now) }},
		{titleGolden, func(ctx context.Context, now time.Time) loop.BriefSection { return goldenSection(ctx, p, ns, now) }},
		{titlePods, func(ctx context.Context, now time.Time) loop.BriefSection { return podsSection(ctx, p, ns, now) }},
		{titleMiddleware, func(ctx context.Context, now time.Time) loop.BriefSection { return middlewareSection(ctx, p, now) }},
	}
	if cfg.PodStat {
		defs = append(defs, def{titlePodStat, func(ctx context.Context, now time.Time) loop.BriefSection { return podStatSection(ctx, p, now) }})
	}
	if cfg.Kube != nil {
		k := &kubeEnv{client: cfg.Kube, hidden: cfg.Prom.Hidden}
		defs = append(defs, def{titleChanges, func(ctx context.Context, now time.Time) loop.BriefSection { return changesSection(ctx, k, now) }})
	}

	return func(ctx context.Context) []loop.BriefSection {
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		now := clock()

		// 每一节一个 goroutine，结果放进各自带缓冲的 channel：等不到的节不会让它的 goroutine 卡在发送上。
		chans := make([]chan loop.BriefSection, len(defs))
		for i, d := range defs {
			ch := make(chan loop.BriefSection, 1)
			chans[i] = ch
			go func() {
				defer func() {
					// 排版里的意外不能拖垮整次诊断：这一节写成没查到。
					if r := recover(); r != nil {
						ch <- loop.BriefSection{Title: d.title, Failed: true, Text: "the overview of this section could not be built (internal error)"}
					}
				}()
				ch <- d.run(ctx, now)
			}()
		}

		out := make([]loop.BriefSection, len(defs))
		var late <-chan time.Time
		for i, ch := range chans {
			select {
			case s := <-ch:
				out[i] = s
				continue
			case <-ctx.Done():
			}
			if late == nil {
				t := time.NewTimer(lateGrace)
				defer t.Stop()
				late = t.C
			}
			select {
			case s := <-ch:
				out[i] = s
			case <-late:
				// 计时器只响一次：后面的节不再等，它们要么已经在 channel 里，要么算没查到。
				select {
				case s := <-ch:
					out[i] = s
				default:
					out[i] = loop.BriefSection{Title: defs[i].title, Failed: true, Text: notInTime(timeout)}
				}
				late = closedChan
			}
		}
		return out
	}
}

// closedChan 是一个已经关闭的 channel，计时器响过之后用它让后面的 select 立即走 default 一侧。
var closedChan = func() <-chan time.Time {
	c := make(chan time.Time)
	close(c)
	return c
}()

func notInTime(timeout time.Duration) string {
	return "not retrieved: the overview has a total time limit of " + timeout.String() + " and this section did not finish in time. Query it yourself with the tools if you need it."
}
