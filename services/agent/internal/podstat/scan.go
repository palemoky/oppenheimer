// Package podstat 读节点的 /proc，按 Pod 汇总 TCP 计数、按容器汇总匿名内存，给 cmd/podstat 输出成 Prometheus 的指标
// （设计文档 6b-pod-stats）。Pod 的 UID 和容器号从 cgroup 路径来，名字从本节点 Pod 的 informer 查。
//
// 只读 cgroup、stat、status 和 net/snmp、net/netstat；不读 cmdline、environ，任何地方都不输出进程名。
package podstat

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"iter"
	"maps"
	"os"
	"slices"
	"strconv"
	"time"
)

// PodTCP 是一个 Pod 的网络命名空间的 TCP 计数。
type PodTCP struct {
	Namespace, Pod                 string
	OutSegs, RetransSegs, Timeouts uint64
}

// ContainerMemory 是一个容器里进程的 RssAnon 之和，按 origin 分两份（字节）。
type ContainerMemory struct {
	Namespace, Pod, Container string
	Entrypoint, Other         uint64
}

// Result 是一次扫描的结果，切片按标签排好序。
type Result struct {
	TCP    []PodTCP
	Memory []ContainerMemory
	// Processes 是在 Pod 的容器里、读到了的进程数；Unmatched 是其中 Pod 还不在缓存里、这次没报的。
	Processes, Unmatched int
	// ReadErrors 是读失败、又不是因为进程退出的次数。
	ReadErrors uint64
	Duration   time.Duration
}

// Scanner 扫一遍 /proc，按 Pod、容器归类。
type Scanner struct {
	root *os.Root
	pods Pods
}

// NewScanner 用 root（通常是 /proc）和 Pod 的查询建 Scanner。root 由调用方关闭。
func NewScanner(root *os.Root, pods Pods) *Scanner {
	return &Scanner{root: root, pods: pods}
}

type containerKey struct{ podUID, id string }

// Scan 扫一遍。只有列不出 /proc 时返回错误；单个进程读不到的跳过，记在 ReadErrors 里。
func (s *Scanner) Scan(ctx context.Context) (Result, error) {
	start := time.Now()
	var res Result
	entries, err := fs.ReadDir(s.root.FS(), ".")
	if err != nil {
		return res, fmt.Errorf("list proc: %w", err)
	}
	byPod := map[string][]*proc{}
	byContainer := map[containerKey][]*proc{}
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return res, fmt.Errorf("scan: %w", err)
		}
		p, err := readProc(s.root, pid)
		switch {
		case err == nil:
		case errors.Is(err, errNotPod), errors.Is(err, errZombie), gone(err):
			continue
		default:
			res.ReadErrors++
			continue
		}
		res.Processes++
		byPod[p.podUID] = append(byPod[p.podUID], &p)
		k := containerKey{p.podUID, p.container}
		byContainer[k] = append(byContainer[k], &p)
	}

	// 同一个 Pod 的名字可能对着两个 UID（StatefulSet 的 Pod 重建，旧的还没退完），标签相同的合在一起。
	tcp := map[[2]string]*PodTCP{}
	mem := map[[3]string]*ContainerMemory{}
	known := map[string]Pod{}
	for uid, procs := range byPod {
		pod, ok := s.pods.Pod(uid)
		if !ok {
			res.Unmatched += len(procs)
			continue
		}
		known[uid] = pod
		if pod.HostNetwork {
			continue
		}
		// 同一个 Pod 的容器（包括 pause）共用网络命名空间，读一个进程就够。按进程号从小到大试，
		// 通常是最早起来的 pause。
		slices.SortFunc(procs, func(a, b *proc) int { return cmp.Compare(a.pid, b.pid) })
		for _, p := range procs {
			c, err := readTCP(s.root, p.pid)
			if err != nil {
				if !gone(err) {
					res.ReadErrors++
				}
				continue
			}
			k := [2]string{pod.Namespace, pod.Name}
			t := tcp[k]
			if t == nil {
				t = &PodTCP{Namespace: pod.Namespace, Pod: pod.Name}
				tcp[k] = t
			}
			t.OutSegs += c.outSegs
			t.RetransSegs += c.retransSegs
			t.Timeouts += c.timeouts
			break
		}
	}
	for k, procs := range byContainer {
		pod, ok := known[k.podUID]
		if !ok {
			continue
		}
		// 不在 containerStatuses 里的是 pause（沙箱），或者刚起来、状态还没写回的容器：都不报。
		name, ok := pod.Containers[k.id]
		if !ok {
			continue
		}
		mk := [3]string{pod.Namespace, pod.Name, name}
		m := mem[mk]
		if m == nil {
			m = &ContainerMemory{Namespace: pod.Namespace, Pod: pod.Name, Container: name}
			mem[mk] = m
		}
		entry, other := splitOrigin(procs)
		m.Entrypoint += entry
		m.Other += other
	}

	res.TCP = slices.SortedFunc(derefs(maps.Values(tcp)), func(a, b PodTCP) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Pod, b.Pod))
	})
	res.Memory = slices.SortedFunc(derefs(maps.Values(mem)), func(a, b ContainerMemory) int {
		return cmp.Or(cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Pod, b.Pod), cmp.Compare(a.Container, b.Container))
	})
	res.Duration = time.Since(start)
	return res, nil
}

func derefs[T any](seq iter.Seq[*T]) iter.Seq[T] {
	return func(yield func(T) bool) {
		for p := range seq {
			if !yield(*p) {
				return
			}
		}
	}
}

// splitOrigin 把一个容器的进程分成 1 号进程的子孙和其余的，返回两边的 RssAnon 之和。
func splitOrigin(procs []*proc) (entrypoint, other uint64) {
	// 1 号进程：最里面一层的进程号是 1。容器里的进程自己又建了进程命名空间时会有不止一个，取层数最少的那个。
	var init *proc
	for _, p := range procs {
		if p.nsInit && (init == nil || p.nsDepth < init.nsDepth || p.nsDepth == init.nsDepth && p.pid < init.pid) {
			init = p
		}
	}
	if init == nil {
		// 共用进程命名空间的 Pod，1 号进程是 pause，不在这个容器里。分不出来就都算服务自己的。
		for _, p := range procs {
			entrypoint += p.rssAnon
		}
		return entrypoint, 0
	}
	byPID := make(map[int]*proc, len(procs))
	for _, p := range procs {
		byPID[p.pid] = p
	}
	for _, p := range procs {
		if descends(p, init, byPID) {
			entrypoint += p.rssAnon
		} else {
			other += p.rssAnon
		}
	}
	return entrypoint, other
}

// descends 沿父进程往上走，只在这个容器的进程里走：exec 进来的进程的父进程是容器外的 shim，
// 从外面放进 cgroup 的进程的父进程也在外面，走到容器外就不是。
func descends(p, init *proc, byPID map[int]*proc) bool {
	// 步数有上限：扫描不是原子的，进程号复用时父链理论上能绕成环。
	for range len(byPID) + 1 {
		if p.pid == init.pid {
			return true
		}
		parent, ok := byPID[p.ppid]
		if !ok {
			return false
		}
		p = parent
	}
	return false
}
