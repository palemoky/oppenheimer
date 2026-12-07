package brief

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

const titleChanges = "Recent changes (last 2h)"

// changeWindow 是“最近”的范围。
const changeWindow = 2 * time.Hour

// maxChangeLines 是每一小节最多列几行，多的写明省了几行。
const maxChangeLines = 12

// kubeEnv 是“最近的变更”用的 Kubernetes 连接，建好之后只读。
type kubeEnv struct {
	client kubernetes.Interface
	hidden *tool.Hidden
}

// change 是一条变更：when 用来排序（新的在前），fact 是给 Raw 的结构化记录。
type kchange struct {
	when time.Time
	line string
	fact map[string]any
}

// changesSection 列所有命名空间（隐藏的除外）的 Pod、ReplicaSet、Deployment，找出最近 2 小时的变更。
// 看所有命名空间而不只是业务的：中间件的 Pod 重启、入口的发布同样可能是原因。
func changesSection(ctx context.Context, k *kubeEnv, now time.Time) loop.BriefSection {
	sec := loop.BriefSection{Title: titleChanges}
	var (
		pods        []corev1.Pod
		rss         []appsv1.ReplicaSet
		deps        []appsv1.Deployment
		podErr      error
		rsErr       error
		depErr      error
		wg          sync.WaitGroup
		listOptions = metav1.ListOptions{}
	)
	wg.Go(func() {
		l, err := k.client.CoreV1().Pods(metav1.NamespaceAll).List(ctx, listOptions)
		if err != nil {
			podErr = err
			return
		}
		pods = l.Items
	})
	wg.Go(func() {
		l, err := k.client.AppsV1().ReplicaSets(metav1.NamespaceAll).List(ctx, listOptions)
		if err != nil {
			rsErr = err
			return
		}
		rss = l.Items
	})
	wg.Go(func() {
		l, err := k.client.AppsV1().Deployments(metav1.NamespaceAll).List(ctx, listOptions)
		if err != nil {
			depErr = err
			return
		}
		deps = l.Items
	})
	wg.Wait()
	if podErr != nil && rsErr != nil && depErr != nil {
		sec.Failed = true
		sec.Text = "not retrieved: " + kubeErrText(ctx, podErr)
		return sec
	}
	pods = slices.DeleteFunc(pods, func(p corev1.Pod) bool { return k.hidden.Namespace(p.Namespace) })
	rss = slices.DeleteFunc(rss, func(r appsv1.ReplicaSet) bool { return k.hidden.Namespace(r.Namespace) })
	deps = slices.DeleteFunc(deps, func(d appsv1.Deployment) bool { return k.hidden.Namespace(d.Namespace) })
	since := now.Add(-changeWindow)

	var b strings.Builder
	fmt.Fprintf(&b, "Kubernetes changes since %s (all namespaces), newest first; now is %s.\n", since.UTC().Format(time.RFC3339), now.UTC().Format(time.RFC3339))
	facts := map[string]any{}
	empty := true
	write := func(title string, err error, cs []kchange, extra string) {
		b.WriteString(title + ":\n")
		if err != nil {
			fmt.Fprintf(&b, "  not retrieved (%s)\n", kubeErrText(ctx, err))
			empty = false
			return
		}
		if len(cs) == 0 && extra == "" {
			b.WriteString("  none\n")
			return
		}
		empty = false
		slices.SortStableFunc(cs, func(x, y kchange) int { return y.when.Compare(x.when) })
		list := make([]any, 0, len(cs))
		for i, c := range cs {
			if i == maxChangeLines {
				fmt.Fprintf(&b, "  (%d in total; the %d older ones are not shown)\n", len(cs), len(cs)-i)
				break
			}
			b.WriteString("  " + c.line + "\n")
			list = append(list, c.fact)
		}
		if extra != "" {
			b.WriteString("  " + extra + "\n")
		}
		facts[title] = list
	}

	notReady, restarts, created, jobNote := podChanges(pods, now, since)
	write("Pods not ready", podErr, notReady, "")
	write("Container restarts", podErr, restarts, "")
	write("New pods", podErr, created, jobNote)
	var rolloutErr error
	if rsErr != nil && depErr != nil {
		rolloutErr = rsErr
	}
	write("Rollouts (Deployments whose ReplicaSets changed)", rolloutErr, rollouts(rss, deps, now, since), "")
	if rsErr != nil && depErr == nil || rsErr == nil && depErr != nil {
		b.WriteString("  (partial: one of the ReplicaSet and Deployment lists was not retrieved)\n")
	}
	if empty {
		b.WriteString("Nothing changed: all pods are ready, no container restarted, no pod was created and no Deployment rolled out.\n")
	}
	b.WriteString("Queries used: Kubernetes lists of pods, replicasets and deployments in all namespaces; kube_get and kube_events show details.\n")
	text := b.String()
	if len(text) > maxSectionBytes {
		text = text[:maxSectionBytes] + "\n(cut)\n"
	}
	sec.Text = strings.ToValidUTF8(text, "")
	if raw, err := json.Marshal(facts); err == nil {
		sec.Raw = raw
	}
	return sec
}

// podChanges 从 Pod 列表里找出没就绪的、最近重启过容器的、最近新建的。Job 建的 Pod（CronJob 每几分钟一个）
// 不逐个列，按 CronJob 数个数，失败的单独列：逐个列会把真正的变更挤出去。
func podChanges(pods []corev1.Pod, now, since time.Time) (notReady, restarts, created []kchange, jobNote string) {
	jobPods := map[string]int{}
	jobFailed := 0
	for i := range pods {
		p := &pods[i]
		name := p.Namespace + "/" + p.Name
		ownerKind, ownerName := owner(p.OwnerReferences)
		isJob := ownerKind == "Job"

		if r, when, ok := notReadyReason(p); ok {
			line := fmt.Sprintf("%s phase=%s %s", name, cmp.Or(string(p.Status.Phase), "Unknown"), r)
			if !when.IsZero() {
				line += fmt.Sprintf(" since %s (%s ago)", when.UTC().Format(time.RFC3339), fmtAgo(now.Sub(when)))
			}
			notReady = append(notReady, kchange{when: when, line: line, fact: map[string]any{"pod": name, "phase": p.Status.Phase, "reason": r, "since": when}})
		}

		statuses := slices.Concat(p.Status.InitContainerStatuses, p.Status.ContainerStatuses)
		for _, c := range statuses {
			t := c.LastTerminationState.Terminated
			if c.RestartCount == 0 || t == nil || t.FinishedAt.Time.Before(since) {
				continue
			}
			at := t.FinishedAt.Time
			line := fmt.Sprintf("%s container=%s restarts=%d last terminated %s (%s ago) reason=%s exitCode=%d",
				name, c.Name, c.RestartCount, at.UTC().Format(time.RFC3339), fmtAgo(now.Sub(at)), cmp.Or(t.Reason, "-"), t.ExitCode)
			restarts = append(restarts, kchange{when: at, line: line, fact: map[string]any{
				"pod": name, "container": c.Name, "restarts": c.RestartCount, "finishedAt": at, "reason": t.Reason, "exitCode": t.ExitCode,
			}})
		}

		ct := p.CreationTimestamp.Time
		if ct.Before(since) {
			continue
		}
		if isJob {
			// Job 的名字是 <CronJob>-<时间戳>，去掉最后一段就是 CronJob；不是 CronJob 建的就按 Job 名。
			cj := ownerName
			if i := strings.LastIndexByte(cj, '-'); i > 0 {
				cj = cj[:i]
			}
			jobPods[p.Namespace+"/"+cj]++
			if p.Status.Phase == corev1.PodFailed {
				jobFailed++
			}
			continue
		}
		line := fmt.Sprintf("%s created %s (%s ago)", name, ct.UTC().Format(time.RFC3339), fmtAgo(now.Sub(ct)))
		if ownerKind != "" {
			line += fmt.Sprintf(" by %s/%s", ownerKind, ownerName)
		}
		created = append(created, kchange{when: ct, line: line, fact: map[string]any{"pod": name, "created": ct, "owner": ownerKind + "/" + ownerName}})
	}
	if len(jobPods) > 0 {
		var parts []string
		total := 0
		for _, k := range slices.Sorted(maps.Keys(jobPods)) {
			parts = append(parts, fmt.Sprintf("%s x%d", k, jobPods[k]))
			total += jobPods[k]
		}
		jobNote = fmt.Sprintf("plus %d pods created by Jobs (%s), %d of them failed (failed ones are listed under Pods not ready)", total, strings.Join(parts, ", "), jobFailed)
	}
	return notReady, restarts, created, jobNote
}

// notReadyReason 报告一个 Pod 是不是没就绪，以及原因（等待中的容器的原因，或者 Ready 条件的原因）和从什么时候起。
// 跑完了的 Pod（Succeeded）不算。
func notReadyReason(p *corev1.Pod) (string, time.Time, bool) {
	if p.Status.Phase == corev1.PodSucceeded {
		return "", time.Time{}, false
	}
	var ready *corev1.PodCondition
	for i := range p.Status.Conditions {
		if p.Status.Conditions[i].Type == corev1.PodReady {
			ready = &p.Status.Conditions[i]
		}
	}
	if p.Status.Phase == corev1.PodRunning && ready != nil && ready.Status == corev1.ConditionTrue && p.DeletionTimestamp == nil {
		return "", time.Time{}, false
	}
	var reasons []string
	if p.DeletionTimestamp != nil {
		reasons = append(reasons, "terminating")
	}
	for _, c := range slices.Concat(p.Status.InitContainerStatuses, p.Status.ContainerStatuses) {
		switch {
		case c.State.Waiting != nil:
			reasons = append(reasons, fmt.Sprintf("%s waiting %s", c.Name, c.State.Waiting.Reason))
		case c.State.Terminated != nil && c.State.Terminated.ExitCode != 0:
			reasons = append(reasons, fmt.Sprintf("%s terminated %s exitCode=%d", c.Name, c.State.Terminated.Reason, c.State.Terminated.ExitCode))
		case !c.Ready && c.State.Running != nil && !slices.ContainsFunc(p.Status.InitContainerStatuses, func(s corev1.ContainerStatus) bool { return s.Name == c.Name }):
			reasons = append(reasons, c.Name+" running but not ready")
		}
	}
	var since time.Time
	if ready != nil {
		since = ready.LastTransitionTime.Time
		if len(reasons) == 0 && ready.Reason != "" {
			reasons = append(reasons, "Ready="+string(ready.Status)+" "+ready.Reason)
		}
	}
	if p.Status.Reason != "" {
		reasons = append(reasons, p.Status.Reason)
	}
	if since.IsZero() {
		since = p.CreationTimestamp.Time
	}
	return strings.Join(reasons, "; "), since, true
}

// rollouts 找最近 2 小时的发布：Deployment 名下新建的 ReplicaSet，或者 Progressing 条件最近更新过
// （回滚到旧的 ReplicaSet 时不新建，只有这个条件会变）。
func rollouts(rss []appsv1.ReplicaSet, deps []appsv1.Deployment, now, since time.Time) []kchange {
	byDep := map[string]kchange{}
	for _, rs := range rss {
		kind, dep := owner(rs.OwnerReferences)
		ct := rs.CreationTimestamp.Time
		if kind != "Deployment" || ct.Before(since) {
			continue
		}
		key := rs.Namespace + "/" + dep
		desired := int32(0)
		if rs.Spec.Replicas != nil {
			desired = *rs.Spec.Replicas
		}
		line := fmt.Sprintf("%s: new ReplicaSet %s (revision %s) created %s (%s ago), ready %d/%d",
			key, rs.Name, cmp.Or(rs.Annotations["deployment.kubernetes.io/revision"], "?"), ct.UTC().Format(time.RFC3339), fmtAgo(now.Sub(ct)), rs.Status.ReadyReplicas, desired)
		if prev, ok := byDep[key]; !ok || ct.After(prev.when) {
			byDep[key] = kchange{when: ct, line: line, fact: map[string]any{"deployment": key, "replicaSet": rs.Name, "created": ct}}
		}
	}
	for _, d := range deps {
		key := d.Namespace + "/" + d.Name
		if _, ok := byDep[key]; ok {
			continue
		}
		for _, c := range d.Status.Conditions {
			if c.Type != appsv1.DeploymentProgressing || c.LastUpdateTime.Time.Before(since) {
				continue
			}
			at := c.LastUpdateTime.Time
			line := fmt.Sprintf("%s: rollout status changed %s (%s ago): %s %s, ready %d/%d", key, at.UTC().Format(time.RFC3339), fmtAgo(now.Sub(at)), c.Reason, c.Message, d.Status.ReadyReplicas, d.Status.Replicas)
			byDep[key] = kchange{when: at, line: line, fact: map[string]any{"deployment": key, "reason": c.Reason, "message": c.Message, "updated": at}}
		}
	}
	return slices.Collect(maps.Values(byDep))
}

func owner(refs []metav1.OwnerReference) (kind, name string) {
	for _, r := range refs {
		if r.Controller != nil && *r.Controller {
			return r.Kind, r.Name
		}
	}
	if len(refs) > 0 {
		return refs[0].Kind, refs[0].Name
	}
	return "", ""
}

// kubeErrText 是给模型看的失败原因。client-go 的错误带着 apiserver 的地址，不原样给。
func kubeErrText(ctx context.Context, err error) string {
	switch {
	case ctx.Err() != nil && errors.Is(ctx.Err(), context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded):
		return "the Kubernetes API did not answer within the overview's time limit"
	case apierrors.IsForbidden(err):
		return "forbidden for the agent's service account"
	}
	if r := apierrors.ReasonForError(err); r != metav1.StatusReasonUnknown {
		return "the Kubernetes API answered " + string(r)
	}
	return "cannot reach the Kubernetes API"
}
