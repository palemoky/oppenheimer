package podstat

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// 假的 /proc 用到的容器号和 cgroup 路径。
var (
	idPauseA = strings.Repeat("a0", 32)
	idApp    = strings.Repeat("a1", 32)
	idSide   = strings.Repeat("a2", 32)
	idHost   = strings.Repeat("b1", 32)
	idStatic = strings.Repeat("c1", 32)
	idPauseD = strings.Repeat("d0", 32)
	idShare1 = strings.Repeat("d1", 32)
	idShare2 = strings.Repeat("d2", 32)
	idLost   = strings.Repeat("e1", 32)

	uidA      = "18581f16-2ba2-4b89-9bfd-542521755f90"
	uidB      = "22222222-2ba2-4b89-9bfd-542521755f90"
	hashC     = "0123456789abcdef0123456789abcdef" // 静态 Pod 的 config.hash
	uidD      = "44444444-2ba2-4b89-9bfd-542521755f90"
	uidE      = "55555555-2ba2-4b89-9bfd-542521755f90"
	shimPID   = 90
	hostInitP = 1
)

func burstable(uid, id string) string {
	return fmt.Sprintf("0::/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod%s.slice/cri-containerd-%s.scope\n",
		strings.ReplaceAll(uid, "-", "_"), id)
}

func guaranteed(uid, id string) string {
	return fmt.Sprintf("0::/kubepods.slice/kubepods-pod%s.slice/cri-containerd-%s.scope\n", strings.ReplaceAll(uid, "-", "_"), id)
}

type fakeProc struct {
	pid, ppid int
	cgroup    string
	comm      string
	state     string // 默认 S
	nspid     []int
	rssKB     uint64
	// tcp 为 nil 时没有 net 目录（读的时候像进程已经退出）。
	tcp *tcpCounters
	// noStat 模拟读到一半退出：cgroup 还在，stat 没了。
	noStat bool
}

// snmp、netstat 的列故意和真实内核的不完全一样（多一列、顺序不同），代码必须按列名找。
func writeProcs(t *testing.T, procs []fakeProc) *os.Root {
	t.Helper()
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("self/status", "Name:\tpodstat\n") // 不是数字，要被跳过
	for _, p := range procs {
		d := strconv.Itoa(p.pid)
		write(d+"/cgroup", p.cgroup)
		if p.noStat {
			continue
		}
		state := p.state
		if state == "" {
			state = "S"
		}
		comm := p.comm
		if comm == "" {
			comm = "proc"
		}
		write(d+"/stat", fmt.Sprintf("%d (%s) %s %d 1 1 0 -1 4194560 100 0 0 0\n", p.pid, comm, state, p.ppid))
		ns := make([]string, len(p.nspid))
		for i, n := range p.nspid {
			ns[i] = strconv.Itoa(n)
		}
		write(d+"/status", fmt.Sprintf("Name:\t%s\nState:\t%s\nNSpid:\t%s\nVmRSS:\t%d kB\nRssAnon:\t%8d kB\nRssFile:\t1 kB\n",
			comm, state, strings.Join(ns, "\t"), p.rssKB+1, p.rssKB))
		if p.tcp != nil {
			write(d+"/net/snmp", fmt.Sprintf("Ip: Forwarding DefaultTTL\nIp: 1 64\n"+
				"Tcp: RtoAlgorithm RtoMin RtoMax MaxConn ActiveOpens RetransSegs OutSegs NewColumn\n"+
				"Tcp: 1 200 120000 -1 7 %d %d 5\nUdp: InDatagrams\nUdp: 3\n", p.tcp.retransSegs, p.tcp.outSegs))
			write(d+"/net/netstat", fmt.Sprintf("TcpExt: SyncookiesSent TCPTimeouts TCPLossProbes\nTcpExt: 0 %d 4\n"+
				"IpExt: InNoRoutes\nIpExt: 0\n", p.tcp.timeouts))
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	return root
}

type fakePods map[string]Pod

func (f fakePods) Pod(uid string) (Pod, bool) {
	p, ok := f[uid]
	return p, ok
}

func testPods() fakePods {
	return fakePods{
		uidA:  {Namespace: "shop", Name: "order-0", Containers: map[string]string{idApp: "order", idSide: "istio-proxy"}},
		uidB:  {Namespace: "kube-system", Name: "proxy-x", HostNetwork: true, Containers: map[string]string{idHost: "proxy"}},
		hashC: {Namespace: "kube-system", Name: "etcd-node1", Containers: map[string]string{idStatic: "etcd"}},
		uidD: {
			Namespace: "shop", Name: "shared-0",
			Containers: map[string]string{idShare1: "app", idShare2: "helper"},
		},
	}
}

func testProcs() []fakeProc {
	sub := strings.TrimSuffix(burstable(uidA, idApp), "\n") + "/worker.slice/nested\n"
	return []fakeProc{
		// 节点上的进程和内核线程：不在 Pod 里。
		{pid: hostInitP, ppid: 0, cgroup: "0::/init.scope\n", nspid: []int{1}, rssKB: 999},
		{pid: 2, ppid: 0, cgroup: "0::/\n", nspid: []int{2}},
		{pid: shimPID, ppid: 1, cgroup: "0::/system.slice/containerd.service\n", nspid: []int{90}, rssKB: 999},

		// Pod A：pause 没有 net（读不到，换下一个进程），tini 带两层子进程，第二层在容器自建的子 cgroup 里；
		// 两个 exec 进来的（父进程是 shim、父进程号是 0），一个从外面放进 cgroup 的（父进程是节点的 1 号）。
		{pid: 100, ppid: shimPID, cgroup: burstable(uidA, idPauseA), nspid: []int{100, 1}, rssKB: 1},
		{
			pid: 101, ppid: shimPID, cgroup: burstable(uidA, idApp), comm: "tini", nspid: []int{101, 1}, rssKB: 1,
			tcp: &tcpCounters{outSegs: 1000, retransSegs: 7, timeouts: 2},
		},
		{pid: 102, ppid: 101, cgroup: burstable(uidA, idApp), comm: "a) (b c)", nspid: []int{102, 7}, rssKB: 100},
		{pid: 103, ppid: 102, cgroup: sub, nspid: []int{103, 8}, rssKB: 10},
		{pid: 104, ppid: shimPID, cgroup: burstable(uidA, idApp), nspid: []int{104, 30}, rssKB: 2000},
		{pid: 105, ppid: 0, cgroup: burstable(uidA, idApp), nspid: []int{105, 31}, rssKB: 300},
		{pid: 106, ppid: hostInitP, cgroup: burstable(uidA, idApp), nspid: []int{106}, rssKB: 40},
		{pid: 107, ppid: 101, cgroup: burstable(uidA, idApp), state: "Z", nspid: []int{107, 9}},
		{pid: 108, ppid: 101, cgroup: burstable(uidA, idApp), noStat: true},
		// 边车容器：同一个 Pod，自己的 1 号进程。
		{pid: 110, ppid: shimPID, cgroup: burstable(uidA, idSide), nspid: []int{110, 1}, rssKB: 50},
		{pid: 111, ppid: 110, cgroup: burstable(uidA, idSide), nspid: []int{111, 12}, rssKB: 5},

		// Pod B：hostNetwork，只报内存。
		{
			pid: 120, ppid: shimPID, cgroup: guaranteed(uidB, idHost), nspid: []int{120, 1}, rssKB: 3,
			tcp: &tcpCounters{outSegs: 1 << 40},
		},

		// Pod C：静态 Pod，cgroup 里是 config.hash。
		{
			pid: 130, ppid: shimPID, cgroup: guaranteed(hashC, idStatic), nspid: []int{130, 1}, rssKB: 4,
			tcp: &tcpCounters{outSegs: 9, retransSegs: 0, timeouts: 0},
		},

		// Pod D：共用进程命名空间，1 号进程是 pause，两个容器里都找不到 1 号。
		{
			pid: 200, ppid: shimPID, cgroup: burstable(uidD, idPauseD), nspid: []int{200, 1},
			tcp: &tcpCounters{outSegs: 50, retransSegs: 1, timeouts: 0},
		},
		{pid: 201, ppid: shimPID, cgroup: burstable(uidD, idShare1), nspid: []int{201, 2}, rssKB: 6},
		{pid: 202, ppid: shimPID, cgroup: burstable(uidD, idShare2), nspid: []int{202, 3}, rssKB: 7},
		{pid: 203, ppid: 202, cgroup: burstable(uidD, idShare2), nspid: []int{203, 4}, rssKB: 8},

		// Pod E：缓存里还没有。
		{pid: 300, ppid: shimPID, cgroup: burstable(uidE, idLost), nspid: []int{300, 1}, rssKB: 1},
	}
}

func TestScan(t *testing.T) {
	res, err := NewScanner(writeProcs(t, testProcs()), testPods()).Scan(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	wantTCP := []PodTCP{
		{Namespace: "kube-system", Pod: "etcd-node1", OutSegs: 9},
		{Namespace: "shop", Pod: "order-0", OutSegs: 1000, RetransSegs: 7, Timeouts: 2},
		{Namespace: "shop", Pod: "shared-0", OutSegs: 50, RetransSegs: 1},
	}
	if fmt.Sprint(res.TCP) != fmt.Sprint(wantTCP) {
		t.Errorf("TCP:\n got %v\nwant %v", res.TCP, wantTCP)
	}

	const kb = 1 << 10
	wantMem := []ContainerMemory{
		{Namespace: "kube-system", Pod: "etcd-node1", Container: "etcd", Entrypoint: 4 * kb},
		{Namespace: "kube-system", Pod: "proxy-x", Container: "proxy", Entrypoint: 3 * kb},
		{Namespace: "shop", Pod: "order-0", Container: "istio-proxy", Entrypoint: 55 * kb},
		// tini、子进程、子 cgroup 里的孙进程；exec 进来的两个和放进来的一个是 other。
		{Namespace: "shop", Pod: "order-0", Container: "order", Entrypoint: 111 * kb, Other: 2340 * kb},
		{Namespace: "shop", Pod: "shared-0", Container: "app", Entrypoint: 6 * kb},
		{Namespace: "shop", Pod: "shared-0", Container: "helper", Entrypoint: 15 * kb},
	}
	if fmt.Sprint(res.Memory) != fmt.Sprint(wantMem) {
		t.Errorf("Memory:\n got %v\nwant %v", res.Memory, wantMem)
	}
	// 读到的 Pod 里的进程：A 有 9 个（僵尸和读到一半退出的不算），B、C 各 1，D 4，E 1。
	if res.Processes != 16 || res.Unmatched != 1 {
		t.Errorf("Processes = %d, Unmatched = %d; want 16, 1", res.Processes, res.Unmatched)
	}
	if res.ReadErrors != 0 {
		t.Errorf("ReadErrors = %d, want 0 (exits are not errors)", res.ReadErrors)
	}
}

// 同一个 Pod 的进程都读不到网络计数时不报 TCP，也不算读错（都是进程退出）。
func TestScanNoReadableNetns(t *testing.T) {
	procs := []fakeProc{{pid: 101, ppid: shimPID, cgroup: burstable(uidA, idApp), nspid: []int{101, 1}, rssKB: 1}}
	res, err := NewScanner(writeProcs(t, procs), testPods()).Scan(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(res.TCP) != 0 || len(res.Memory) != 1 || res.ReadErrors != 0 {
		t.Errorf("got TCP %v, Memory %v, ReadErrors %d", res.TCP, res.Memory, res.ReadErrors)
	}
}

func TestScanCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := NewScanner(writeProcs(t, testProcs()), testPods()).Scan(ctx); err == nil {
		t.Fatal("want an error from a canceled scan")
	}
}

func TestParseCgroup(t *testing.T) {
	id := strings.Repeat("ab", 32)
	tests := []struct {
		name, in  string
		uid, cont string
		ok        bool
	}{
		{
			"systemd burstable", "0::/kubepods.slice/kubepods-burstable.slice/kubepods-burstable-pod18581f16_2ba2_4b89_9bfd_542521755f90.slice/cri-containerd-" + id + ".scope\n",
			"18581f16-2ba2-4b89-9bfd-542521755f90", id, true,
		},
		{"systemd guaranteed", "0::/kubepods.slice/kubepods-pod18581f16_2ba2.slice/cri-containerd-" + id + ".scope\n", "18581f16-2ba2", id, true},
		{"sub cgroup", "0::/kubepods.slice/kubepods-besteffort.slice/kubepods-besteffort-podx_y.slice/cri-containerd-" + id + ".scope/a/b\n", "x-y", id, true},
		{"relative to own cgroup namespace", "0::/../../kubepods-burstable-podx_y.slice/cri-containerd-" + id + ".scope\n", "x-y", id, true},
		{"relative cgroupfs", "0::/../../podx-y/" + id + "\n", "x-y", id, true},
		{"cgroupfs", "0::/kubepods/burstable/podx-y/" + id + "\n", "x-y", id, true},
		{"v1", "12:memory:/kubepods/podx-y/" + id + "\n1:name=systemd:/kubepods/podx-y/" + id + "\n", "x-y", id, true},
		{"crio", "0::/kubepods.slice/kubepods-podx.slice/crio-" + id + ".scope\n", "x", id, true},
		{"crio conmon", "0::/kubepods.slice/kubepods-podx.slice/crio-conmon-" + id + ".scope\n", "", "", false},
		{"pod level", "0::/kubepods.slice/kubepods-podx.slice\n", "", "", false},
		{"node", "0::/system.slice/containerd.service\n", "", "", false},
		{"kernel thread", "0::/\n", "", "", false},
		{"pod outside kubepods", "0::/user.slice/user-podx.slice/cri-containerd-" + id + ".scope\n", "", "", false},
		{"short id", "0::/kubepods.slice/kubepods-podx.slice/cri-containerd-abc.scope\n", "", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			uid, cont, ok := parseCgroup([]byte(tt.in))
			if uid != tt.uid || cont != tt.cont || ok != tt.ok {
				t.Errorf("got (%q, %q, %v), want (%q, %q, %v)", uid, cont, ok, tt.uid, tt.cont, tt.ok)
			}
		})
	}
}

func TestParseStat(t *testing.T) {
	ppid, zombie, err := parseStat([]byte("42 (x) Z (y) R 17 1 1\n"))
	if err != nil || ppid != 17 || zombie {
		t.Errorf("got (%d, %v, %v), want (17, false, nil)", ppid, zombie, err)
	}
	if _, _, err := parseStat([]byte("42 x R 17")); err == nil {
		t.Error("want an error without comm")
	}
}

func TestCountersMissingColumn(t *testing.T) {
	if _, err := counters([]byte("Tcp: OutSegs\nTcp: 1\n"), "Tcp:", "RetransSegs"); err == nil {
		t.Error("want an error for a missing column")
	}
	if _, err := counters([]byte("Tcp: OutSegs RetransSegs\nTcp: 1\n"), "Tcp:", "OutSegs"); err == nil {
		t.Error("want an error for a short value line")
	}
}
