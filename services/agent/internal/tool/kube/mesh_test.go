package kube

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// meshGVRs 是 Istio 那六种的 GVR 和 kind，夹具和 fake 的列表类型都按它登记。
var meshGVRs = map[k8sschema.GroupVersionResource]string{
	gvrVirtualService:      "VirtualService",
	gvrDestinationRule:     "DestinationRule",
	gvrSidecar:             "Sidecar",
	gvrEnvoyFilter:         "EnvoyFilter",
	gvrPeerAuthentication:  "PeerAuthentication",
	gvrAuthorizationPolicy: "AuthorizationPolicy",
}

// chaosRunLabel 是故障注入工具给它建的对象打的运行标签，模型不能看到。
const chaosRunLabel = "oppenheimer.chaos/run"

// meshObj 建一个 Istio 对象，带着注入工具的运行标签、last-applied 注解和 managedFields：这些都不能给模型看。
func meshObj(gvr k8sschema.GroupVersionResource, ns, name string, created time.Duration, spec map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{"spec": spec}}
	u.SetAPIVersion(gvr.GroupVersion().String())
	u.SetKind(meshGVRs[gvr])
	u.SetNamespace(ns)
	u.SetName(name)
	u.SetCreationTimestamp(ago(created))
	u.SetGeneration(2)
	u.SetLabels(map[string]string{chaosRunLabel: "r7-latency", "app": "order"})
	u.SetAnnotations(map[string]string{lastApplied: `{"metadata":{"labels":{"oppenheimer.chaos/run":"r7-latency"}},"note":"LAST-APPLIED-COPY"}`})
	_ = unstructured.SetNestedSlice(u.Object, []any{map[string]any{"manager": "chaos-injector", "operation": "Apply"}}, "metadata", "managedFields")
	return u
}

func meshFake(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	lists := make(map[k8sschema.GroupVersionResource]string, len(meshGVRs))
	for gvr, kind := range meshGVRs {
		lists[gvr] = kind + "List"
	}
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), lists, objs...)
}

// meshFixture 是 oppenheimer 命名空间里的一套流量配置（照集群上的形状），EnvoyFilter 一个都没有。
func meshFixture() *dynamicfake.FakeDynamicClient {
	vs := meshObj(gvrVirtualService, "oppenheimer", "order", 4*time.Minute, map[string]any{
		"hosts": []any{"order"},
		"http": []any{map[string]any{
			"name":    "from-gateway",
			"match":   []any{map[string]any{"sourceLabels": map[string]any{"app": "gateway"}}},
			"retries": map[string]any{"attempts": int64(0)},
			"route":   []any{map[string]any{"destination": map[string]any{"host": "order"}}},
			"timeout": "3s",
		}},
	})
	_ = unstructured.SetNestedField(vs.Object, map[string]any{
		"conditions": []any{map[string]any{
			"type": "Reconciled", "status": "True", "lastTransitionTime": now.Add(-3 * time.Minute).Format(time.RFC3339),
		}},
		"validationMessages": []any{map[string]any{
			"type": map[string]any{"code": "IST0101", "name": "ReferencedResourceNotFound"}, "level": "ERROR",
			"description": "Referenced host not found: \"orders\"",
		}},
	}, "status")
	dr := meshObj(gvrDestinationRule, "oppenheimer", "order-from-gateway", 30*24*time.Hour, map[string]any{
		"host":             "order",
		"workloadSelector": map[string]any{"matchLabels": map[string]any{"app": "gateway"}},
		"trafficPolicy": map[string]any{
			"connectionPool":   map[string]any{"http": map[string]any{"http2MaxRequests": int64(64)}},
			"outlierDetection": map[string]any{"consecutive5xxErrors": int64(5), "baseEjectionTime": "30s"},
		},
	})
	return meshFake(
		vs, dr,
		meshObj(gvrDestinationRule, "oppenheimer", "stock", time.Hour, map[string]any{"host": "stock"}),
		meshObj(gvrSidecar, "oppenheimer", "default", time.Hour, map[string]any{"egress": []any{map[string]any{"hosts": []any{"./*"}}}}),
		meshObj(gvrSidecar, "oppenheimer", "order", time.Hour, map[string]any{"workloadSelector": map[string]any{"labels": map[string]any{"app": "order"}}}),
		meshObj(gvrPeerAuthentication, "oppenheimer", "default", time.Hour, map[string]any{"mtls": map[string]any{"mode": "STRICT"}}),
		meshObj(gvrAuthorizationPolicy, "oppenheimer", "order-deny", time.Hour, map[string]any{
			"action": "DENY", "selector": map[string]any{"matchLabels": map[string]any{"app": "order"}},
		}),
		meshObj(gvrAuthorizationPolicy, "oppenheimer", "allow-all", time.Hour, map[string]any{}),
	)
}

func meshTools(t *testing.T, d *dynamicfake.FakeDynamicClient, hidden *tool.Hidden) map[string]tool.Tool {
	t.Helper()
	m := make(map[string]tool.Tool)
	cfg := Config{Client: fake.NewClientset(), Dynamic: d, Mesh: true, Now: func() time.Time { return now }, Hidden: hidden}
	for _, tl := range New(cfg) {
		m[tl.Def().Name] = tl
	}
	return m
}

func meshCall(t *testing.T, d *dynamicfake.FakeDynamicClient, name, input string) (tool.Result, error) {
	t.Helper()
	return meshTools(t, d, nil)[name].Call(t.Context(), jsontext.Value(input))
}

func mustMeshCall(t *testing.T, d *dynamicfake.FakeDynamicClient, name, input string) tool.Result {
	t.Helper()
	res, err := meshCall(t, d, name, input)
	if err != nil {
		t.Fatalf("%s %s: %v", name, input, err)
	}
	return res
}

// 开关没打开（或者没给 dynamic 客户端）时，工具定义和以前逐字节一样，Istio 的 kind 照样被拒，也不去调 dynamic 客户端。
func TestMeshOffIsUnchanged(t *testing.T) {
	defs := func(cfg Config) []byte {
		var ds []any
		for _, tl := range New(cfg) {
			ds = append(ds, tl.Def())
		}
		b, err := json.Marshal(ds, json.Deterministic(true))
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	c, d := fake.NewClientset(), meshFixture()
	ref := defs(Config{Client: c})
	for name, cfg := range map[string]Config{
		"dynamic without mesh": {Client: c, Dynamic: d},
		"mesh without dynamic": {Client: c, Mesh: true},
	} {
		if got := defs(cfg); !bytes.Equal(got, ref) {
			t.Errorf("%s: tool definitions changed", name)
		}
	}
	// 以前的白名单，一个字都不差。
	const before = "Pod, Node, Deployment, StatefulSet, DaemonSet, ReplicaSet, Job, CronJob, Service, EndpointSlice, " +
		"HorizontalPodAutoscaler, PersistentVolumeClaim, Event"
	if baseKinds.allowed != before || strings.Contains(string(ref), "VirtualService") || strings.Contains(string(ref), "Istio") {
		t.Errorf("the default allowlist changed: %s", baseKinds.allowed)
	}
	on := defs(Config{Client: c, Dynamic: d, Mesh: true})
	for _, k := range []string{"VirtualService", "DestinationRule", "Sidecar", "EnvoyFilter", "PeerAuthentication", "AuthorizationPolicy"} {
		if !strings.Contains(string(on), k) {
			t.Errorf("with mesh on the descriptions do not list %s", k)
		}
	}

	for _, tl := range New(Config{Client: c, Dynamic: d, Now: func() time.Time { return now }}) {
		var in string
		switch tl.Def().Name {
		case "kube_get":
			in = `{"kind":"vs","namespace":"oppenheimer"}`
		case "kube_describe":
			in = `{"kind":"VirtualService","namespace":"oppenheimer","name":"order"}`
		default:
			continue
		}
		if _, err := tl.Call(t.Context(), jsontext.Value(in)); err == nil || !strings.Contains(err.Error(), "not allowed") {
			t.Errorf("%s %s with mesh off: err = %v", tl.Def().Name, in, err)
		}
	}
	if n := len(d.Actions()); n != 0 {
		t.Errorf("mesh off made %d dynamic calls", n)
	}
}

func TestMeshAliases(t *testing.T) {
	for alias, want := range map[string]string{
		"vs": "VirtualService", "VirtualServices": "VirtualService", "dr": "DestinationRule", "destinationrule": "DestinationRule",
		"sidecar": "Sidecar", "Sidecars": "Sidecar", "ef": "EnvoyFilter", "envoyfilters": "EnvoyFilter",
		"pa": "PeerAuthentication", "peerauthentications": "PeerAuthentication",
		"ap": "AuthorizationPolicy", "AuthorizationPolicies": "AuthorizationPolicy", "po": "Pod",
	} {
		s, err := withMeshKinds.lookup(alias)
		if err != nil || s.kind != want {
			t.Errorf("kind %q = %v, %v; want %s", alias, s, err, want)
		}
	}
	for _, k := range []string{"sc", "gateway", "serviceentry", "secret", "virtualservice.networking.istio.io"} {
		if _, err := withMeshKinds.lookup(k); err == nil {
			t.Errorf("kind %q must be rejected", k)
		}
	}
}

func TestMeshGet(t *testing.T) {
	d := meshFixture()
	for _, tc := range []struct {
		kind string
		want []string
	}{
		{"vs", []string{`VirtualService in namespace "oppenheimer": 1`, "NAME", "HOSTS", "order", "4m"}},
		{"dr", []string{`DestinationRule in namespace "oppenheimer": 2`, "order (for workloads app=gateway)", "30d", "stock"}},
		{"sidecar", []string{"WORKLOADS", "<whole namespace>", "app=order"}},
		{"pa", []string{"MTLS", "STRICT"}},
		{"ap", []string{"ACTION", "DENY app=order", "ALLOW <whole namespace>"}},
	} {
		text := mustMeshCall(t, d, "kube_get", fmt.Sprintf(`{"kind":%q,"namespace":"oppenheimer"}`, tc.kind)).Text
		for _, w := range tc.want {
			if !strings.Contains(text, w) {
				t.Errorf("get %s misses %q:\n%s", tc.kind, w, text)
			}
		}
	}
	// 一个都没有的种类：数目是 0，不是错误。
	if text := mustMeshCall(t, d, "kube_get", `{"kind":"ef","namespace":"oppenheimer"}`).Text; text != "EnvoyFilter in namespace \"oppenheimer\": 0\n" {
		t.Errorf("empty list = %q", text)
	}
	// 所有命名空间、按名字、按标签选择器。
	if text := mustMeshCall(t, d, "kube_get", `{"kind":"vs"}`).Text; !strings.Contains(text, "NAMESPACE") || !strings.Contains(text, "oppenheimer") {
		t.Errorf("all namespaces:\n%s", text)
	}
	if text := mustMeshCall(t, d, "kube_get", `{"kind":"dr","namespace":"oppenheimer","name":"stock"}`).Text; !strings.Contains(text, "stock") || strings.Contains(text, "gateway") {
		t.Errorf("by name:\n%s", text)
	}
	if _, err := meshCall(t, d, "kube_get", `{"kind":"vs","namespace":"oppenheimer","name":"nope"}`); err == nil ||
		err.Error() != `virtualservice "nope" in namespace "oppenheimer" not found; use kube_get to list what exists` {
		t.Errorf("missing object: %v", err)
	}
}

func TestMeshDescribe(t *testing.T) {
	d := meshFixture()
	text := mustMeshCall(t, d, "kube_describe", `{"kind":"vs","namespace":"oppenheimer","name":"order"}`).Text
	for _, want := range []string{
		"VirtualService: order\nNamespace: oppenheimer\nCreated: 2026-11-24T02:56:00Z (4m ago)\nGeneration: 2\nSpec:\n",
		"  hosts:\n  - order\n",
		"name: from-gateway",
		"timeout: 3s",
		"attempts: 0",
		"sourceLabels:",
		"Conditions:\n  Reconciled=True since 2026-11-24T02:57:00Z (3m ago)\n",
		"Validation messages:\n  ERROR IST0101 ReferencedResourceNotFound: Referenced host not found: \"orders\"\n",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("describe misses %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "Events") || strings.Contains(text, "\nLabels:") || strings.Contains(text, "Annotations") {
		t.Errorf("describe of an Istio object must not have events or labels:\n%s", text)
	}
	// 不给命名空间时按名字在所有命名空间里找。
	text = mustMeshCall(t, d, "kube_describe", `{"kind":"destinationrule","name":"order-from-gateway"}`).Text
	for _, want := range []string{"host: order", "outlierDetection:", "consecutive5xxErrors: 5", "http2MaxRequests: 64", "matchLabels:"} {
		if !strings.Contains(text, want) {
			t.Errorf("describe dr misses %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "Conditions") || strings.Contains(text, "Validation") {
		t.Errorf("no status, nothing about it:\n%s", text)
	}
}

func TestMeshDescribeTruncatesLongSpec(t *testing.T) {
	var routes []any
	for i := range 200 {
		routes = append(routes, map[string]any{"name": fmt.Sprintf("route-%03d", i), "timeout": "1s"})
	}
	d := meshFake(meshObj(gvrVirtualService, "oppenheimer", "big", time.Hour, map[string]any{"hosts": []any{"big"}, "http": routes}))
	res := mustMeshCall(t, d, "kube_describe", `{"kind":"vs","namespace":"oppenheimer","name":"big"}`)
	if !strings.Contains(res.Text, "[spec truncated: the YAML is ") || !strings.Contains(res.Text, "this tool cannot show the rest]") {
		t.Fatalf("no truncation note:\n%.300s", res.Text)
	}
	if strings.Contains(res.Text, "route-199") || !strings.Contains(res.Text, "route-000") {
		t.Errorf("truncation kept the wrong part")
	}
	if len(res.Text) > maxSpecYAML+maxSpecYAML/2 {
		t.Errorf("text is %d bytes", len(res.Text))
	}
	// Raw 里是整个对象。
	if !strings.Contains(string(res.Raw), "route-199") {
		t.Error("Raw lost the end of the spec")
	}
}

// 标签（注入工具的运行标签）、注解（last-applied 是一整份副本）和 managedFields 在 Text 和 Raw 里都不出现。
func TestMeshHidesLabelsAndAnnotations(t *testing.T) {
	d := meshFixture()
	for _, tc := range []struct{ tool, input, keep string }{
		{"kube_get", `{"kind":"vs"}`, "order"},
		{"kube_get", `{"kind":"vs","namespace":"oppenheimer","name":"order"}`, "order"},
		{"kube_get", `{"kind":"vs","namespace":"oppenheimer","selector":"app=order"}`, "order"},
		{"kube_get", `{"kind":"ap","namespace":"oppenheimer"}`, "DENY"},
		{"kube_describe", `{"kind":"vs","namespace":"oppenheimer","name":"order"}`, "from-gateway"},
		{"kube_describe", `{"kind":"dr","name":"order-from-gateway"}`, "outlierDetection"},
	} {
		res := mustMeshCall(t, d, tc.tool, tc.input)
		for what, out := range map[string]string{"Text": res.Text, "Raw": string(res.Raw)} {
			for _, bad := range []string{"chaos", "LAST-APPLIED-COPY", "last-applied", "managedFields", "r7-latency"} {
				if strings.Contains(strings.ToLower(out), strings.ToLower(bad)) {
					t.Errorf("%s %s: %s contains %q:\n%s", tc.tool, tc.input, what, bad, out)
				}
			}
		}
		if !strings.Contains(res.Text, tc.keep) || !strings.Contains(string(res.Raw), tc.keep) {
			t.Errorf("%s %s lost %q", tc.tool, tc.input, tc.keep)
		}
		if !jsontext.Value(res.Raw).IsValid() {
			t.Errorf("%s %s: Raw is not valid JSON", tc.tool, tc.input)
		}
	}
	// 夹具本身没有被改：去掉的只是这次调用拿到的副本。
	u, err := d.Resource(gvrVirtualService).Namespace("oppenheimer").Get(t.Context(), "order", metav1.GetOptions{})
	if err != nil || u.GetLabels()[chaosRunLabel] == "" {
		t.Errorf("stored object was modified: %v", err)
	}
}

func TestMeshErrors(t *testing.T) {
	gr := gvrVirtualService.GroupResource()
	// CRD 没装：apiserver 回纯文本的 404，client-go 包成带 UnexpectedServerResponse 的 StatusError（对着集群核对过）。
	for verb, inputs := range map[string][]string{
		"get":  {`{"kind":"vs","namespace":"oppenheimer","name":"order"}`},
		"list": {`{"kind":"vs","namespace":"oppenheimer"}`, `{"kind":"vs"}`, `{"kind":"vs","name":"order"}`},
	} {
		d := meshFixture()
		d.PrependReactor(verb, "virtualservices", func(a k8stesting.Action) (bool, runtime.Object, error) {
			name := ""
			if g, ok := a.(k8stesting.GetAction); ok {
				name = g.GetName()
			}
			return true, nil, apierrors.NewGenericServerResponse(404, verb, gr, name, "404 page not found", 0, true)
		})
		for _, in := range inputs {
			_, err := meshCall(t, d, "kube_get", in)
			if err == nil || !strings.Contains(err.Error(), "this cluster does not have the VirtualService resource (virtualservices, networking.istio.io/v1)") ||
				strings.Contains(err.Error(), "not found") {
				t.Errorf("%s reactor, kube_get %s: err = %v", verb, in, err)
			}
		}
	}

	// 没有权限：和内置类型一样走 apiError，不带原始错误。
	d := meshFixture()
	d.PrependReactor("list", "authorizationpolicies", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(gvrAuthorizationPolicy.GroupResource(), "", errors.New("RBAC: system:serviceaccount:monitoring:agent"))
	})
	_, err := meshCall(t, d, "kube_get", `{"kind":"ap","namespace":"oppenheimer"}`)
	if err == nil || err.Error() != `the agent is not permitted to read authorizationpolicies in namespace "oppenheimer"` {
		t.Errorf("forbidden: %v", err)
	}
	if _, err := meshCall(t, meshFixture(), "kube_describe", `{"kind":"pa","name":"nope"}`); err == nil ||
		!strings.Contains(err.Error(), `peerauthentication "nope" not found in any namespace`) {
		t.Errorf("missing object: %v", err)
	}
}
