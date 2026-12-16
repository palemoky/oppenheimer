package brief

import (
	"net/http"
	"os"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool/prom"
)

// TestLive 对着真的集群只读地查一遍概况，把各节打印出来，看实际长什么样。平时跳过。
//
//	kubectl -n monitoring port-forward svc/kps-prometheus 19090:9090
//	OPPENHEIMER_BRIEF_LIVE_PROM=http://127.0.0.1:19090 KUBECONFIG=~/.kube/oppenheimer.yaml \
//	  go test -run TestLive -v ./internal/brief/
func TestLive(t *testing.T) {
	base := os.Getenv("OPPENHEIMER_BRIEF_LIVE_PROM")
	if base == "" {
		t.Skip("OPPENHEIMER_BRIEF_LIVE_PROM is not set")
	}
	cfg := Config{
		Prom:      prom.Config{BaseURL: base, HTTP: &http.Client{}, Hidden: tool.NewHidden(tool.DefaultHiddenNamespaces, tool.DefaultHiddenAPIGroups)},
		Namespace: "oppenheimer",
		PodStat:   true,
	}
	if kc := os.Getenv("KUBECONFIG"); kc != "" {
		rc, err := clientcmd.BuildConfigFromFlags("", kc)
		if err != nil {
			t.Fatal(err)
		}
		cs, err := kubernetes.NewForConfig(rc)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Kube = cs
	}
	start := time.Now()
	secs := New(cfg)(t.Context())
	t.Logf("took %s", time.Since(start))
	for i, s := range secs {
		t.Logf("=== b%d %s (failed=%v, %d bytes, raw %d bytes)\n%s", i+1, s.Title, s.Failed, len(s.Text), len(s.Raw), s.Text)
	}
}
