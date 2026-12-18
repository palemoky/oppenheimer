package podstat

import (
	"context"
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// Pod 是扫描要用到的 Pod 信息。
type Pod struct {
	Namespace, Name string
	HostNetwork     bool
	// Containers 是容器号到容器名，含 init 容器（原生边车在这里）和临时容器。
	Containers map[string]string
}

// Pods 按 cgroup 路径里的 UID 查 Pod。
type Pods interface {
	Pod(cgroupUID string) (Pod, bool)
}

// configHash 是静态 Pod 的注解：kubelet 给静态 Pod 建 cgroup 用的是它，API 里的镜像 Pod 另有一个 UID。
const configHash = "kubernetes.io/config.hash"

const cgroupUIDIndex = "cgroupUID"

// listTimeout 是列出本节点 Pod 的一次请求的上限。
const listTimeout = 30 * time.Second

// cgroupUID 是 Pod 在 cgroup 路径里的 UID。
func cgroupUID(p *corev1.Pod) string {
	if h := p.Annotations[configHash]; h != "" {
		return h
	}
	return string(p.UID)
}

// PodIndex 用 informer 缓存本节点的 Pod。
type PodIndex struct {
	informer cache.SharedIndexInformer
}

// NewPodIndex 建只看 node 上的 Pod 的 informer，要调 Run 才开始同步。
func NewPodIndex(client kubernetes.Interface, node string) (*PodIndex, error) {
	selector := fields.OneTermEqualSelector("spec.nodeName", node).String()
	pods := client.CoreV1().Pods(metav1.NamespaceAll)
	lw := &cache.ListWatch{
		ListWithContextFunc: func(ctx context.Context, o metav1.ListOptions) (runtime.Object, error) {
			ctx, cancel := context.WithTimeout(ctx, listTimeout)
			defer cancel()
			o.FieldSelector = selector
			return pods.List(ctx, o)
		},
		// watch 是长连接，服务端按 informer 给的 timeoutSeconds（5 到 10 分钟）断开，这里不再设时限。
		WatchFuncWithContext: func(ctx context.Context, o metav1.ListOptions) (watch.Interface, error) {
			o.FieldSelector = selector
			return pods.Watch(ctx, o)
		},
	}
	// 带上 client：informer 据此判断能不能用流式的 watch list，不能的（测试里的 fake）退回先 list 再 watch。
	inf := cache.NewSharedIndexInformer(cache.ToListWatcherWithWatchListSemantics(lw, client), &corev1.Pod{}, 0, cache.Indexers{
		cgroupUIDIndex: func(obj any) ([]string, error) {
			p, ok := obj.(*corev1.Pod)
			if !ok {
				return nil, nil
			}
			return []string{cgroupUID(p)}, nil
		},
	})
	// 只留用得到的字段：Pod 对象的 managedFields、spec 占大头，节点上的 Pod 全缓存着。
	if err := inf.SetTransform(trimPod); err != nil {
		return nil, fmt.Errorf("set transform: %w", err)
	}
	return &PodIndex{informer: inf}, nil
}

func trimPod(obj any) (any, error) {
	p, ok := obj.(*corev1.Pod)
	if !ok {
		return obj, nil // DeletedFinalStateUnknown 之类，原样交给 informer
	}
	out := &corev1.Pod{
		Name:            p.Name,
		Namespace:       p.Namespace,
		UID:             p.UID,
		ResourceVersion: p.ResourceVersion,
		Spec:            corev1.PodSpec{HostNetwork: p.Spec.HostNetwork},
	}
	if h := p.Annotations[configHash]; h != "" {
		out.Annotations = map[string]string{configHash: h}
	}
	keep := func(in []corev1.ContainerStatus) []corev1.ContainerStatus {
		var s []corev1.ContainerStatus
		for _, c := range in {
			if c.ContainerID != "" {
				s = append(s, corev1.ContainerStatus{Name: c.Name, ContainerID: c.ContainerID})
			}
		}
		return s
	}
	out.Status.ContainerStatuses = keep(p.Status.ContainerStatuses)
	out.Status.InitContainerStatuses = keep(p.Status.InitContainerStatuses)
	out.Status.EphemeralContainerStatuses = keep(p.Status.EphemeralContainerStatuses)
	return out, nil
}

// Run 同步并保持缓存，ctx 结束时返回。
func (x *PodIndex) Run(ctx context.Context) { x.informer.RunWithContext(ctx) }

// HasSynced 表示第一次列出已经完成。
func (x *PodIndex) HasSynced() bool { return x.informer.HasSynced() }

// Pod 实现 Pods。
func (x *PodIndex) Pod(uid string) (Pod, bool) {
	objs, err := x.informer.GetIndexer().ByIndex(cgroupUIDIndex, uid)
	if err != nil || len(objs) == 0 {
		return Pod{}, false
	}
	p, ok := objs[0].(*corev1.Pod)
	if !ok {
		return Pod{}, false
	}
	return podInfo(p), true
}

func podInfo(p *corev1.Pod) Pod {
	out := Pod{Namespace: p.Namespace, Name: p.Name, HostNetwork: p.Spec.HostNetwork, Containers: map[string]string{}}
	for _, list := range [][]corev1.ContainerStatus{
		p.Status.ContainerStatuses, p.Status.InitContainerStatuses, p.Status.EphemeralContainerStatuses,
	} {
		for _, c := range list {
			// containerd://<id>、cri-o://<id>、docker://<id>
			if _, id, ok := strings.Cut(c.ContainerID, "://"); ok && id != "" {
				out.Containers[id] = c.Name
			}
		}
	}
	return out
}
