package agent

import (
	"bytes"
	"os"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/yaml"
)

// podstat 有 hostPID，看得见节点上的全部进程：这里核对它的其余权限没有被放宽。
func TestPodstatManifestIsLockedDown(t *testing.T) {
	raw, err := os.ReadFile("../../deploy/cluster/monitoring/podstat.yaml")
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	var (
		roles []rbacv1.ClusterRole
		ds    []appsv1.DaemonSet
		other []string
	)
	for i, doc := range bytes.Split(raw, []byte("\n---")) {
		var kind struct {
			Kind string `json:"kind"`
		}
		if err := yaml.Unmarshal(doc, &kind); err != nil {
			t.Fatalf("document %d: %v", i, err)
		}
		switch kind.Kind {
		case "ClusterRole":
			var r rbacv1.ClusterRole
			if err := yaml.UnmarshalStrict(doc, &r); err != nil {
				t.Fatalf("parse ClusterRole: %v", err)
			}
			roles = append(roles, r)
		case "DaemonSet":
			var d appsv1.DaemonSet
			if err := yaml.UnmarshalStrict(doc, &d); err != nil {
				t.Fatalf("parse DaemonSet: %v", err)
			}
			ds = append(ds, d)
		case "", "ServiceAccount", "ClusterRoleBinding", "PodMonitor":
		default:
			other = append(other, kind.Kind)
		}
	}
	if len(other) > 0 {
		t.Errorf("unexpected kinds %v: a Role or RoleBinding here would widen the permissions", other)
	}

	if len(roles) != 1 {
		t.Fatalf("got %d ClusterRoles, want 1", len(roles))
	}
	rules := roles[0].Rules
	if len(rules) != 1 || !slices.Equal(rules[0].APIGroups, []string{""}) || !slices.Equal(rules[0].Resources, []string{"pods"}) ||
		!slices.Equal(rules[0].Verbs, []string{"list", "watch"}) || len(rules[0].ResourceNames) > 0 || len(rules[0].NonResourceURLs) > 0 {
		t.Errorf("ClusterRole rules = %+v, want only pods list, watch", rules)
	}

	if len(ds) != 1 {
		t.Fatalf("got %d DaemonSets, want 1", len(ds))
	}
	spec := ds[0].Spec.Template.Spec
	if !spec.HostPID || spec.HostNetwork || spec.HostIPC {
		t.Errorf("hostPID %v, hostNetwork %v, hostIPC %v; want only hostPID", spec.HostPID, spec.HostNetwork, spec.HostIPC)
	}
	if len(spec.Volumes) > 0 {
		t.Errorf("volumes %v: it reads /proc through hostPID and needs no host paths", spec.Volumes)
	}
	psc := spec.SecurityContext
	if psc == nil || psc.RunAsNonRoot == nil || !*psc.RunAsNonRoot || psc.RunAsUser == nil || *psc.RunAsUser == 0 ||
		psc.SeccompProfile == nil || psc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("pod securityContext = %+v, want non-root and RuntimeDefault seccomp", psc)
	}
	if len(spec.Containers) != 1 || len(spec.InitContainers) > 0 {
		t.Fatalf("want exactly one container")
	}
	c := spec.Containers[0]
	sc := c.SecurityContext
	if sc == nil || sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation ||
		sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem ||
		sc.Capabilities == nil || !slices.Equal(sc.Capabilities.Drop, []corev1.Capability{"ALL"}) || len(sc.Capabilities.Add) > 0 ||
		(sc.Privileged != nil && *sc.Privileged) || (sc.RunAsUser != nil && *sc.RunAsUser == 0) {
		t.Errorf("container securityContext = %+v, want no privilege escalation, read-only root, all capabilities dropped", sc)
	}
	if !slices.Equal(c.Command, []string{"/app/podstat"}) {
		t.Errorf("command = %v, want [/app/podstat]", c.Command)
	}
	if c.Resources.Limits.Memory().IsZero() {
		t.Error("no memory limit")
	}
}
