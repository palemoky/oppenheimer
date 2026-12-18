package kube

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/yaml"
)

// 这个文件是 Istio 的六种流量和安全配置：超时、重试、摘除、并发上限、mTLS、授权、Envoy 过滤器都在这些 CRD 里，
// 而不在内置类型里。不引入 Istio 的 client-go，走 client-go 的 dynamic 客户端。
//
// 边界和内置类型一样（kube.go 的包注释）：这里是一张写死的表，每种资源一个固定的 GVR（组/版本/资源）、
// 自己的别名和列表摘要。模型给的 kind 只在白名单里查，查不到就拒绝，不会拿它去拼一个 GVR，
// 所以 dynamic 客户端读不到这六种以外的任何东西。
//
// describe 的正文是 spec 原样渲染的 YAML：这些对象的 spec 本身就是配置，手工挑字段反而会漏掉要紧的那个。
// 不给 labels 和 annotations，Raw 里也去掉（见 redactMesh）。

// maxSpecYAML 是 describe 里 spec 的 YAML 最多给多少字节，超过的截在这之前的最后一个整行。
const maxSpecYAML = 6 << 10

// maxValidationMessages 是 describe 里最多列几条 Istio 的校验消息。
const maxValidationMessages = 10

// 版本按 Istio 1.32 核对过：前三种和后两种 v1 是存储版本，EnvoyFilter 只有 v1alpha3。
var (
	gvrVirtualService      = k8sschema.GroupVersionResource{Group: "networking.istio.io", Version: "v1", Resource: "virtualservices"}
	gvrDestinationRule     = k8sschema.GroupVersionResource{Group: "networking.istio.io", Version: "v1", Resource: "destinationrules"}
	gvrSidecar             = k8sschema.GroupVersionResource{Group: "networking.istio.io", Version: "v1", Resource: "sidecars"}
	gvrEnvoyFilter         = k8sschema.GroupVersionResource{Group: "networking.istio.io", Version: "v1alpha3", Resource: "envoyfilters"}
	gvrPeerAuthentication  = k8sschema.GroupVersionResource{Group: "security.istio.io", Version: "v1", Resource: "peerauthentications"}
	gvrAuthorizationPolicy = k8sschema.GroupVersionResource{Group: "security.istio.io", Version: "v1", Resource: "authorizationpolicies"}
)

// meshSpecs 是 Istio 的那几种，只在 Config.Mesh 打开时进白名单（withMeshKinds）。都是命名空间级的。
var meshSpecs = []*spec{
	defineMesh("VirtualService", gvrVirtualService, []string{"virtualservice", "virtualservices", "vs"}, "HOSTS", vsSummary),
	defineMesh("DestinationRule", gvrDestinationRule, []string{"destinationrule", "destinationrules", "dr"}, "HOST", drSummary),
	defineMesh("Sidecar", gvrSidecar, []string{"sidecar", "sidecars"}, "WORKLOADS", workloadsSummary),
	defineMesh("EnvoyFilter", gvrEnvoyFilter, []string{"envoyfilter", "envoyfilters", "ef"}, "WORKLOADS", workloadsSummary),
	defineMesh("PeerAuthentication", gvrPeerAuthentication, []string{"peerauthentication", "peerauthentications", "pa"}, "MTLS", paSummary),
	defineMesh("AuthorizationPolicy", gvrAuthorizationPolicy, []string{"authorizationpolicy", "authorizationpolicies", "ap"}, "ACTION", apSummary),
}

// defineMesh 建一种 Istio 资源的 spec：读取走 dynamic 客户端的固定 GVR，列表一行是名字、summary 给的一列摘要、AGE。
func defineMesh(kind string, gvr k8sschema.GroupVersionResource, aliases []string, column string, summary func(spec map[string]any) string) *spec {
	return &spec{
		kind:       kind,
		namespaced: true,
		aliases:    aliases,
		header:     []string{"NAME", column, "AGE"},
		mesh:       true,
		get: func(ctx context.Context, c clients, ns, name string) (object, error) {
			u, err := c.dynamic.Resource(gvr).Namespace(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return nil, notServed(err, kind, gvr, true)
			}
			return u, nil
		},
		list: func(ctx context.Context, c clients, ns string, opts metav1.ListOptions) (page, error) {
			l, err := c.dynamic.Resource(gvr).Namespace(ns).List(ctx, opts)
			if err != nil {
				return page{}, notServed(err, kind, gvr, false)
			}
			items := make([]object, len(l.Items))
			for i := range l.Items {
				items[i] = &l.Items[i]
			}
			return page{items: items, more: l.GetContinue() != "", remaining: l.GetRemainingItemCount()}, nil
		},
		row: func(o object, now time.Time) []string {
			u := o.(*unstructured.Unstructured)
			return []string{u.GetName(), cut(summary(specOf(u)), maxMessageBytes), age(u.GetCreationTimestamp().Time, now)}
		},
		describe: func(b *strings.Builder, o object, now time.Time) {
			describeMesh(b, kind, o.(*unstructured.Unstructured), now)
		},
	}
}

// kindNotServed 是 apiserver 根本没有这种资源（CRD 没装，或者这个版本不提供）。
// 它要和“对象找不到”分开说：后者让模型去列一下，前者列了也一样没有。
type kindNotServed struct {
	kind string
	gvr  k8sschema.GroupVersionResource
}

func (e *kindNotServed) Error() string {
	return fmt.Sprintf("this cluster does not have the %s resource (%s, %s): its Istio CRD is not installed or that version is not served, "+
		"so there are no %s objects to read", e.kind, e.gvr.Resource, e.gvr.GroupVersion(), e.kind)
}

// notServed 认出“资源类型不存在”的 404，换成 kindNotServed；别的错误原样返回，由 apiError 翻译。
//
// 两种 404 的区别：对象不存在时 apiserver 回一个 Status（“virtualservices.networking.istio.io "x" not found”）；
// 路径本身不存在时回的是纯文本的“404 page not found”，client-go 把它包成带 UnexpectedServerResponse 原因的
// StatusError（对着集群核对过）。列表没有“对象不存在”这回事（不存在的命名空间也是空列表），列表的 404 都是前一种。
func notServed(err error, kind string, gvr k8sschema.GroupVersionResource, byName bool) error {
	if !apierrors.IsNotFound(err) {
		return err
	}
	if byName {
		var st apierrors.APIStatus
		if !errors.As(err, &st) {
			return err
		}
		d := st.Status().Details
		unexpected := d == nil || slices.ContainsFunc(d.Causes, func(c metav1.StatusCause) bool {
			return c.Type == metav1.CauseTypeUnexpectedServerResponse
		})
		if !unexpected {
			return err
		}
	}
	return &kindNotServed{kind: kind, gvr: gvr}
}

// redactMesh 去掉 Istio 对象的 labels、annotations 和 managedFields，Text 和 Raw 里都不出现。
//
// 原因：故障注入工具给它建的对象打运行标签（键是 oppenheimer.chaos/run），模型读到就知道这是注入的，
// 等于看了答案；kubectl apply 留下的 last-applied-configuration 注解又是整个对象的一份副本。
// 对象本身（名字、创建时间、spec）是正当的证据，标签不是。managedFields 只是写过它的客户端的记录，没有诊断价值。
func redactMesh(u *unstructured.Unstructured) {
	unstructured.RemoveNestedField(u.Object, "metadata", "labels")
	unstructured.RemoveNestedField(u.Object, "metadata", "annotations")
	unstructured.RemoveNestedField(u.Object, "metadata", "managedFields")
}

// specOf 返回对象的 spec，没有时是空 map（摘要函数对空 map 也给得出结果）。
func specOf(u *unstructured.Unstructured) map[string]any {
	s, _, _ := unstructured.NestedMap(u.Object, "spec")
	return s
}

// wholeNamespace 是没有选择器、对整个命名空间生效时的摘要。
const wholeNamespace = "<whole namespace>"

// workloads 描述一个配置对哪些工作负载生效：选择器的标签，或者 targetRefs，都没有时是整个命名空间。
func workloads(spec map[string]any, selector ...string) string {
	if m, _, _ := unstructured.NestedStringMap(spec, selector...); len(m) > 0 {
		return kv(m)
	}
	refs, _, _ := unstructured.NestedSlice(spec, "targetRefs")
	if ref, ok, _ := unstructured.NestedMap(spec, "targetRef"); ok {
		refs = append(refs, ref)
	}
	var parts []string
	for _, r := range refs {
		m, ok := r.(map[string]any)
		if !ok {
			continue
		}
		k, _, _ := unstructured.NestedString(m, "kind")
		n, _, _ := unstructured.NestedString(m, "name")
		parts = append(parts, k+"/"+n)
	}
	if len(parts) > 0 {
		return "targets " + strings.Join(parts, ",")
	}
	return wholeNamespace
}

func vsSummary(spec map[string]any) string {
	hosts, _, _ := unstructured.NestedStringSlice(spec, "hosts")
	return orNone(strings.Join(hosts, ","))
}

func drSummary(spec map[string]any) string {
	host, _, _ := unstructured.NestedString(spec, "host")
	host = orNone(host)
	if m, _, _ := unstructured.NestedStringMap(spec, "workloadSelector", "matchLabels"); len(m) > 0 {
		host += " (for workloads " + kv(m) + ")"
	}
	return host
}

// workloadsSummary 是 Sidecar 和 EnvoyFilter 的：两者的选择器都是 workloadSelector.labels。
func workloadsSummary(spec map[string]any) string {
	return workloads(spec, "workloadSelector", "labels")
}

func paSummary(spec map[string]any) string {
	mode, _, _ := unstructured.NestedString(spec, "mtls", "mode")
	if mode == "" {
		return "UNSET" // 没写就是继承上一级（命名空间或整个网格）的设置
	}
	return mode
}

func apSummary(spec map[string]any) string {
	action, _, _ := unstructured.NestedString(spec, "action")
	if action == "" {
		action = "ALLOW" // Istio 的默认值
	}
	return action + " " + workloads(spec, "selector", "matchLabels")
}

// describeMesh 写 Istio 对象的 describe：名字、命名空间、创建时间、generation，spec 的 YAML，再简短地附上 status 里的
// conditions 和校验消息。不给 labels 和 annotations（见 redactMesh），不附事件。
func describeMesh(b *strings.Builder, kind string, u *unstructured.Unstructured, now time.Time) {
	fmt.Fprintf(b, "%s: %s\n", kind, u.GetName())
	fmt.Fprintf(b, "Namespace: %s\n", u.GetNamespace())
	fmt.Fprintf(b, "Created: %s\n", stamp(u.GetCreationTimestamp().Time, now))
	if dt := u.GetDeletionTimestamp(); dt != nil {
		fmt.Fprintf(b, "Deleting since: %s\n", stamp(dt.Time, now))
	}
	fmt.Fprintf(b, "Generation: %d\n", u.GetGeneration())
	writeSpecYAML(b, u)
	writeMeshStatus(b, u, now)
}

func writeSpecYAML(b *strings.Builder, u *unstructured.Unstructured) {
	spec, ok := u.Object["spec"]
	if !ok {
		b.WriteString("Spec: <none>\n")
		return
	}
	y, err := yaml.Marshal(spec)
	if err != nil {
		fmt.Fprintf(b, "Spec: could not be rendered (%v)\n", err)
		return
	}
	total := len(y)
	shown := y
	if total > maxSpecYAML {
		shown = y[:maxSpecYAML]
		if i := bytes.LastIndexByte(shown, '\n'); i >= 0 {
			shown = shown[:i+1]
		}
	}
	b.WriteString("Spec:\n")
	for line := range strings.Lines(string(shown)) {
		b.WriteString("  ")
		b.WriteString(line)
	}
	if !bytes.HasSuffix(shown, []byte("\n")) {
		b.WriteString("\n")
	}
	if len(shown) < total {
		fmt.Fprintf(b, "  [spec truncated: the YAML is %d bytes, only the first %d are shown; this tool cannot show the rest]\n", total, len(shown))
	}
}

// writeMeshStatus 附上 status 里的 conditions 和 Istio 的校验消息（istiod 开了状态上报时才有），都没有就什么都不写。
func writeMeshStatus(b *strings.Builder, u *unstructured.Unstructured, now time.Time) {
	status, _, _ := unstructured.NestedMap(u.Object, "status")
	raw, _, _ := unstructured.NestedSlice(status, "conditions")
	var conds []cond
	for _, c := range raw {
		m, ok := c.(map[string]any)
		if !ok {
			continue
		}
		var cd cond
		cd.typ, _, _ = unstructured.NestedString(m, "type")
		cd.status, _, _ = unstructured.NestedString(m, "status")
		cd.reason, _, _ = unstructured.NestedString(m, "reason")
		cd.message, _, _ = unstructured.NestedString(m, "message")
		if ts, _, _ := unstructured.NestedString(m, "lastTransitionTime"); ts != "" {
			cd.since, _ = time.Parse(time.RFC3339, ts)
		}
		conds = append(conds, cd)
	}
	writeConditions(b, conds, now)

	msgs, _, _ := unstructured.NestedSlice(status, "validationMessages")
	if len(msgs) == 0 {
		return
	}
	b.WriteString("Validation messages:\n")
	for _, v := range msgs[:min(len(msgs), maxValidationMessages)] {
		m, ok := v.(map[string]any)
		if !ok {
			continue
		}
		code, _, _ := unstructured.NestedString(m, "type", "code")
		name, _, _ := unstructured.NestedString(m, "type", "name")
		desc, _, _ := unstructured.NestedString(m, "description")
		level := ""
		if l, ok, _ := unstructured.NestedFieldNoCopy(m, "level"); ok {
			level = fmt.Sprint(l)
		}
		fmt.Fprintf(b, "  %s\n", cut(strings.Join(slices.DeleteFunc([]string{level, code, name}, func(s string) bool { return s == "" }), " ")+": "+desc, maxMessageBytes))
	}
	if n := len(msgs) - maxValidationMessages; n > 0 {
		fmt.Fprintf(b, "  [%d more validation messages not shown]\n", n)
	}
}
