package podstat

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strconv"
	"strings"
	"syscall"
)

// proc 是从 /proc/<pid> 读到的一个 Pod 里的进程。
type proc struct {
	pid, ppid int
	podUID    string // cgroup 路径里的写法（静态 Pod 是 config.hash）
	container string // 容器号，不带 containerd:// 这类前缀
	// nsDepth 是 NSpid 的个数（嵌套了几层进程命名空间），nsInit 表示最里面那层的进程号是 1。
	nsDepth int
	nsInit  bool
	rssAnon uint64 // 字节
}

// errNotPod 表示这个进程不在任何 Pod 的容器里（节点上的进程、内核线程、Pod 一级的 cgroup）。
var errNotPod = errors.New("not in a pod container")

// errZombie 表示进程已经退出、还没被回收：没有内存，也读不到网络计数。
var errZombie = errors.New("zombie")

// gone 判断错误是不是进程在读的过程中退出了。这是正常情况，不算读错。
func gone(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ESRCH)
}

// readProc 读一个进程。先读 cgroup，不在 Pod 里的就不再读别的文件：节点上大部分是内核线程和系统进程。
func readProc(root *os.Root, pid int) (proc, error) {
	dir := strconv.Itoa(pid)
	p := proc{pid: pid}
	raw, err := root.ReadFile(dir + "/cgroup")
	if err != nil {
		return p, fmt.Errorf("read cgroup: %w", err)
	}
	var ok bool
	if p.podUID, p.container, ok = parseCgroup(raw); !ok {
		return p, errNotPod
	}
	if raw, err = root.ReadFile(dir + "/stat"); err != nil {
		return p, fmt.Errorf("read stat: %w", err)
	}
	var zombie bool
	if p.ppid, zombie, err = parseStat(raw); err != nil {
		return p, err
	}
	if zombie {
		return p, errZombie
	}
	if raw, err = root.ReadFile(dir + "/status"); err != nil {
		return p, fmt.Errorf("read status: %w", err)
	}
	if err := parseStatus(raw, &p); err != nil {
		return p, err
	}
	return p, nil
}

// parseCgroup 从 /proc/<pid>/cgroup 取 Pod 的 UID 和容器号。认 systemd 驱动的写法
// （kubepods-burstable-pod<uid>.slice/cri-containerd-<id>.scope，UID 里的 - 写成 _）和 cgroupfs 驱动的写法
// （kubepods/burstable/pod<uid>/<id>）。容器号后面还有段（容器自己建的子 cgroup）的，算这个容器。
func parseCgroup(raw []byte) (podUID, container string, ok bool) {
	path, found := "", false
	for line := range strings.Lines(string(raw)) {
		line = strings.TrimRight(line, "\n")
		if p, isV2 := strings.CutPrefix(line, "0::"); isV2 {
			path, found = p, true
			break
		}
		// cgroup v1 的各个层级路径一样，取第一个带 kubepods 的。
		if !found {
			if _, rest, ok := strings.Cut(line, ":"); ok {
				if _, p, ok := strings.Cut(rest, ":"); ok && strings.Contains(p, "kubepods") {
					path, found = p, true
				}
			}
		}
	}
	if !found {
		return "", "", false
	}
	segs := strings.Split(strings.Trim(path, "/"), "/")
	inKubepods := false
	for i, seg := range segs {
		// 读的一方在自己的 cgroup 命名空间里（Kubernetes 在 cgroup v2 上的默认），别的容器的路径是相对它自己的，
		// 前面是几个 ..，kubepods.slice 那一层可能被吃掉。
		if strings.HasPrefix(seg, "kubepods") || seg == ".." {
			inKubepods = true
		}
		if !inKubepods {
			continue
		}
		uid, isPod := podSegment(seg)
		if !isPod {
			continue
		}
		if i+1 >= len(segs) {
			return "", "", false // Pod 一级的 cgroup，不属于哪个容器
		}
		id, isContainer := containerSegment(segs[i+1])
		if !isContainer {
			return "", "", false
		}
		return uid, id, true
	}
	return "", "", false
}

func podSegment(seg string) (string, bool) {
	if s, ok := strings.CutSuffix(seg, ".slice"); ok {
		_, uid, ok := strings.Cut(s, "-pod")
		if !ok || uid == "" {
			return "", false
		}
		return strings.ReplaceAll(uid, "_", "-"), true
	}
	if uid, ok := strings.CutPrefix(seg, "pod"); ok && uid != "" {
		return uid, true
	}
	return "", false
}

// containerPrefixes 是 systemd 驱动下各个运行时的 scope 名前缀。crio-conmon- 是 CRI-O 的监控进程，不是容器，故意不认。
var containerPrefixes = []string{"cri-containerd-", "crio-", "docker-"}

func containerSegment(seg string) (string, bool) {
	id := seg
	if s, ok := strings.CutSuffix(seg, ".scope"); ok {
		id = ""
		for _, prefix := range containerPrefixes {
			if rest, ok := strings.CutPrefix(s, prefix); ok {
				id = rest
				break
			}
		}
	}
	if len(id) != 64 || strings.Trim(id, "0123456789abcdef") != "" {
		return "", false
	}
	return id, true
}

// parseStat 取 /proc/<pid>/stat 的父进程号。comm 在括号里，自己也可能带空格和括号，所以从最后一个 ) 往后数。
func parseStat(raw []byte) (ppid int, zombie bool, err error) {
	_, after, ok := bytes.CutLast(raw, []byte(")"))
	if !ok {
		return 0, false, errors.New("parse stat: no comm")
	}
	fields := strings.Fields(string(after))
	if len(fields) < 2 {
		return 0, false, errors.New("parse stat: too few fields")
	}
	ppid, err = strconv.Atoi(fields[1])
	if err != nil {
		return 0, false, fmt.Errorf("parse stat ppid: %w", err)
	}
	return ppid, fields[0] == "Z", nil
}

// parseStatus 取 NSpid 和 RssAnon。内核线程没有 RssAnon，算 0。
func parseStatus(raw []byte, p *proc) error {
	for line := range strings.Lines(string(raw)) {
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch key {
		case "NSpid":
			ids := strings.Fields(val)
			p.nsDepth = len(ids)
			p.nsInit = len(ids) > 0 && ids[len(ids)-1] == "1"
		case "RssAnon":
			kb, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(val), " kB"), 10, 64)
			if err != nil {
				return fmt.Errorf("parse RssAnon: %w", err)
			}
			p.rssAnon = kb << 10
		}
	}
	return nil
}

// tcpCounters 是一个网络命名空间的 TCP 计数。
type tcpCounters struct {
	outSegs, retransSegs, timeouts uint64
}

// readTCP 读进程所在网络命名空间的 TCP 计数。
func readTCP(root *os.Root, pid int) (tcpCounters, error) {
	dir := strconv.Itoa(pid) + "/net/"
	var c tcpCounters
	raw, err := root.ReadFile(dir + "snmp")
	if err != nil {
		return c, fmt.Errorf("read snmp: %w", err)
	}
	v, err := counters(raw, "Tcp:", "OutSegs", "RetransSegs")
	if err != nil {
		return c, fmt.Errorf("parse snmp: %w", err)
	}
	c.outSegs, c.retransSegs = v[0], v[1]
	if raw, err = root.ReadFile(dir + "netstat"); err != nil {
		return c, fmt.Errorf("read netstat: %w", err)
	}
	if v, err = counters(raw, "TcpExt:", "TCPTimeouts"); err != nil {
		return c, fmt.Errorf("parse netstat: %w", err)
	}
	c.timeouts = v[0]
	return c, nil
}

// counters 在 snmp、netstat 的格式里取几列：同一个前缀的两行，第一行是列名，第二行是值。按列名找，
// 内核加了列位置会变。
func counters(raw []byte, prefix string, names ...string) ([]uint64, error) {
	var header []string
	for line := range strings.Lines(string(raw)) {
		rest, ok := strings.CutPrefix(line, prefix)
		if !ok {
			continue
		}
		if header == nil {
			header = strings.Fields(rest)
			continue
		}
		vals := strings.Fields(rest)
		if len(vals) != len(header) {
			return nil, fmt.Errorf("%s has %d names and %d values", prefix, len(header), len(vals))
		}
		out := make([]uint64, len(names))
		for i, name := range names {
			j := slices.Index(header, name)
			if j < 0 {
				return nil, fmt.Errorf("no column %s%s", prefix, name)
			}
			v, err := strconv.ParseUint(vals[j], 10, 64)
			if err != nil {
				return nil, fmt.Errorf("column %s%s: %w", prefix, name, err)
			}
			out[i] = v
		}
		return out, nil
	}
	return nil, fmt.Errorf("no %s lines", prefix)
}
