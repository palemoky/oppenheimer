package podstat

import (
	"maps"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/cache"
)

func TestPodIndex(t *testing.T) {
	regular := &corev1.Pod{
		Name: "order-0", Namespace: "shop", UID: "uid-1",
		ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "x"}},
		Spec:          corev1.PodSpec{NodeName: "node1"},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "order", ContainerID: "containerd://aaa"},
				{Name: "waiting"}, // 还没起来，没有容器号
			},
			// 原生边车是带 restartPolicy: Always 的 init 容器，状态在这里。
			InitContainerStatuses:      []corev1.ContainerStatus{{Name: "istio-proxy", ContainerID: "containerd://bbb"}},
			EphemeralContainerStatuses: []corev1.ContainerStatus{{Name: "debugger", ContainerID: "containerd://ccc"}},
		},
	}
	static := &corev1.Pod{
		Name: "etcd-node1", Namespace: "kube-system", UID: "mirror-uid",
		Annotations: map[string]string{configHash: "hash1", "kubernetes.io/config.mirror": "hash1", "other": "x"},
		Spec:        corev1.PodSpec{NodeName: "node1", HostNetwork: true},
		Status:      corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "etcd", ContainerID: "containerd://ddd"}}},
	}
	client := fake.NewClientset(regular, static)
	idx, err := NewPodIndex(client, "node1")
	if err != nil {
		t.Fatal(err)
	}
	go idx.Run(t.Context())
	if !cache.WaitForCacheSync(timeoutChan(t, 10*time.Second), idx.HasSynced) {
		t.Fatal("cache did not sync")
	}

	got, ok := idx.Pod("uid-1")
	if !ok || got.Namespace != "shop" || got.Name != "order-0" || got.HostNetwork {
		t.Fatalf("Pod(uid-1) = %+v, %v", got, ok)
	}
	want := map[string]string{"aaa": "order", "bbb": "istio-proxy", "ccc": "debugger"}
	if !maps.Equal(got.Containers, want) {
		t.Errorf("containers = %v, want %v", got.Containers, want)
	}

	// 静态 Pod 用 config.hash 查，API 里的 UID 查不到。
	if _, ok := idx.Pod("mirror-uid"); ok {
		t.Error("static pod found by its API UID")
	}
	got, ok = idx.Pod("hash1")
	if !ok || got.Name != "etcd-node1" || !got.HostNetwork || got.Containers["ddd"] != "etcd" {
		t.Errorf("Pod(hash1) = %+v, %v", got, ok)
	}

	// 缓存里只留用得到的字段。
	obj, ok, err := idx.informer.GetStore().GetByKey("kube-system/etcd-node1")
	if err != nil || !ok {
		t.Fatalf("GetByKey: %v, %v", ok, err)
	}
	p := obj.(*corev1.Pod)
	if len(p.Annotations) != 1 || p.Spec.NodeName != "" || len(p.ManagedFields) != 0 {
		t.Errorf("cached pod is not trimmed: annotations %v, nodeName %q", p.Annotations, p.Spec.NodeName)
	}
}

func timeoutChan(t *testing.T, d time.Duration) <-chan struct{} {
	t.Helper()
	ch := make(chan struct{})
	timer := time.AfterFunc(d, func() { close(ch) })
	t.Cleanup(func() { timer.Stop() })
	return ch
}
