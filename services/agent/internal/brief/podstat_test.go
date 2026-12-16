package brief

import (
	"context"
	"testing"
)

// podStatAnswer 在健康的数据之外，按时刻回答 podstat 那一节。
func podStatAnswer(now, past []smp) func(context.Context, string, string) ([]smp, bool) {
	return func(ctx context.Context, sec, at string) ([]smp, bool) {
		switch {
		case sec != "podstat":
			return healthy(ctx, sec, at)
		case at == "now":
			return now, true
		default:
			return past, true
		}
	}
}

func podStatText(t *testing.T, now, past []smp) (string, bool) {
	t.Helper()
	cfg := testConfig(newFake(t, &fakeProm{answer: podStatAnswer(now, past)}))
	cfg.PodStat = true
	sec, ok := bySection(t, New(cfg)(t.Context()))[titlePodStat]
	if !ok {
		t.Fatal("no podstat section")
	}
	return sec.Text, sec.Failed
}

func TestPodStatListsOnlyWhatIsOver(t *testing.T) {
	tcp := func(sig, pod string, v float64) smp {
		return s(sig, v, "namespace", "shop", "pod", pod, "node", "n1")
	}
	mem := func(origin, pod string, mib float64) smp {
		return s(origin, mib*(1<<20), "namespace", "shop", "pod", pod, "container", "app")
	}
	now := []smp{
		s("pods", 3),
		tcp("ratio", "lossy", 0.031), tcp("segs", "lossy", 420),
		tcp("ratio", "quiet", 0.2), tcp("segs", "quiet", 3), // 比例高但只有几个包
		tcp("ratio", "busy", 0.0004), tcp("segs", "busy", 900), // 包多但比例正常
		mem("other", "lossy", 0.5), mem("entrypoint", "lossy", 60),
		mem("other", "guest", 300), mem("entrypoint", "guest", 70),
		// 隐藏的命名空间照旧不出现。
		s("ratio", 0.5, "namespace", "chaos-mesh", "pod", "daemon"), s("segs", 999, "namespace", "chaos-mesh", "pod", "daemon"),
	}
	past := []smp{s("pods", 3), tcp("ratio", "lossy", 0.0002), tcp("segs", "lossy", 2), mem("entrypoint", "guest", 69), mem("other", "guest", 0)}
	text, failed := podStatText(t, now, past)
	if failed {
		t.Fatalf("failed: %s", text)
	}
	if got, want := line(t, text, "shop/lossy"), "shop/lossy n1 3.1%|0.02%|0.02% 420|2|2"; got != want {
		t.Errorf("tcp row = %q, want %q", got, want)
	}
	if got, want := line(t, text, "shop/guest/app"), "shop/guest/app 300|0|0 70|69|69"; got != want {
		t.Errorf("memory row = %q, want %q", got, want)
	}
	mustNotContain(t, text, "quiet", "busy", "shop/lossy/app", "chaos", "none")
}

func TestPodStatNothingOver(t *testing.T) {
	text, failed := podStatText(t, []smp{s("pods", 76)}, nil)
	if failed {
		t.Fatalf("failed: %s", text)
	}
	mustContain(t, text, "76 pods covered", "segments):\nnone\n", "MiB):\nnone\n")
}

// 采集程序没有部署时不能写成“没有异常”。
func TestPodStatNoSeriesIsNotHealthy(t *testing.T) {
	text, failed := podStatText(t, nil, nil)
	if !failed {
		t.Errorf("not marked as failed: %s", text)
	}
	mustNotContain(t, text, "none")
}

// 没有打开时概况和以前一样，不提这些指标。
func TestPodStatOffByDefault(t *testing.T) {
	secs := bySection(t, New(testConfig(newFake(t, &fakeProm{answer: healthy})))(t.Context()))
	if _, ok := secs[titlePodStat]; ok {
		t.Error("the podstat section is on by default")
	}
	for _, sec := range secs {
		mustNotContain(t, sec.Text, "podstat")
	}
}
