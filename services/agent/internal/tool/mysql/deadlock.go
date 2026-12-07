package mysql

import (
	"fmt"
	"regexp"
	"strings"
	"time"
)

// 这个文件从 SHOW ENGINE INNODB STATUS 里取出 LATEST DETECTED DEADLOCK 那一节并裁剪，都是纯函数。

const (
	// deadlockBudget 是裁过之后整节给模型的上限。
	deadlockBudget = 6 << 10
	// deadlockStmtBytes 是每个事务的语句原文的上限。
	deadlockStmtBytes = 300
	// deadlockLineBytes 是其余每一行的上限。
	deadlockLineBytes = 400
	deadlockTitle     = "LATEST DETECTED DEADLOCK"
)

// deadlockSection 返回 LATEST DETECTED DEADLOCK 那一节的正文（不含标题和上下的横线），到下一个小节的标题为止。
// 没有这一节时 found 为假。
func deadlockSection(status string) (section string, found bool) {
	lines := strings.Split(strings.ReplaceAll(status, "\r\n", "\n"), "\n")
	start := -1
	for i, l := range lines {
		if strings.TrimSpace(l) == deadlockTitle && i > 0 && isRule(lines[i-1]) {
			start = i + 1
			if start < len(lines) && isRule(lines[start]) {
				start++
			}
			break
		}
	}
	if start < 0 {
		return "", false
	}
	end := len(lines)
	for j := start; j < len(lines); j++ {
		// 下一个小节：横线、标题、横线。只认这个形状，节里偶尔出现的单独一行横线不算。
		if isRule(lines[j]) && j+2 < len(lines) && isTitle(lines[j+1]) && isRule(lines[j+2]) {
			end = j
			break
		}
		// 最后一个小节的结尾。
		if strings.HasPrefix(lines[j], "END OF INNODB MONITOR OUTPUT") {
			end = j
			for end > start && isRule(lines[end-1]) {
				end--
			}
			break
		}
	}
	return strings.Trim(strings.Join(lines[start:end], "\n"), "\n"), true
}

func isRule(l string) bool {
	l = strings.TrimSpace(l)
	return len(l) >= 3 && strings.Trim(l, "-=") == ""
}

func isTitle(l string) bool {
	l = strings.TrimSpace(l)
	return l != "" && strings.ToUpper(l) == l && !isRule(l)
}

var (
	// dumpLine 是记录内容的十六进制转储：" 0: len 8; hex 8000000000000001; asc         ;;" 和 " 3: SQL NULL;"。
	dumpLine = regexp.MustCompile(`^\s*\d+: (len \d+; hex |SQL NULL)`)
	// recordHead 是一条记录转储的开头。
	recordHead = regexp.MustCompile(`^\s*Record lock, heap no \d+|PHYSICAL RECORD: n_fields`)
	// threadLine 是事务所在的会话：MySQL thread id 12, OS thread handle 1402, query id 456 10.0.0.5 app updating
	threadLine = regexp.MustCompile(`^MySQL thread id \d+`)
	// detectedAt 是这一节的第一行：2026-12-07 03:12:45 0x7f0123456789 或 2026-12-07 03:12:45 140212345678912。
	detectedAt = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\b`)
)

// trimmedDeadlock 是裁过的一节。
type trimmedDeadlock struct {
	// DetectedAt 是这一节第一行的时间（服务器的本地时间），没有认出来时为空。
	DetectedAt string
	Lines      []string
	// DumpLines 是丢掉的记录转储的行数。
	DumpLines int
	// CutBytes 是因为整节的上限丢掉的字节数。
	CutBytes int
}

// trimDeadlock 按设计裁剪：留事务头、会话那一行、表、索引、锁模式和回滚了哪个；语句原文截到 deadlockStmtBytes；
// 记录的十六进制转储丢掉，丢了多少写明；整节最多 budget 字节，超了从中间截，最后的 WE ROLL BACK 一定留着。
func trimDeadlock(section string, budget int) trimmedDeadlock {
	var td trimmedDeadlock
	lines := strings.Split(section, "\n")
	if len(lines) > 0 {
		if m := detectedAt.FindStringSubmatch(lines[0]); m != nil {
			td.DetectedAt = m[1]
			lines = lines[1:]
		}
	}

	var out []string
	// dropped、records 是当前这一段连着丢掉的行和其中的记录数（一把锁锁住了多少条记录本身是线索：范围扫描会锁很多条）。
	dropped, records := 0, 0
	flushDropped := func() {
		if dropped > 0 {
			if records > 0 {
				out = append(out, fmt.Sprintf("    [record contents of %d locked records: %d lines of hex dump dropped]", records, dropped))
			} else {
				out = append(out, fmt.Sprintf("    [record contents: %d lines of hex dump dropped]", dropped))
			}
			td.DumpLines += dropped
			dropped, records = 0, 0
		}
	}
	for i := 0; i < len(lines); i++ {
		l := strings.TrimRight(lines[i], " \t")
		if recordHead.MatchString(l) {
			dropped++
			records++
			continue
		}
		if dumpLine.MatchString(l) {
			dropped++
			continue
		}
		// 空行不算打断：一把锁的几条记录的转储之间隔着空行，合成一个说明。
		if l == "" {
			continue
		}
		flushDropped()
		out = append(out, cut(l, deadlockLineBytes))
		if !threadLine.MatchString(l) {
			continue
		}
		// 会话那一行之后到空行或下一个 *** 之前是语句的原文，可能有好几行。
		var stmt []string
		for i+1 < len(lines) {
			next := strings.TrimRight(lines[i+1], " \t")
			if next == "" || strings.HasPrefix(next, "***") {
				break
			}
			stmt = append(stmt, next)
			i++
		}
		if len(stmt) > 0 {
			out = append(out, "statement: "+cut(strings.Join(stmt, " "), deadlockStmtBytes))
		}
	}
	flushDropped()

	// 整节的上限：留开头，最后一行（*** WE ROLL BACK TRANSACTION (n)）一定留着。
	total := 0
	for _, l := range out {
		total += len(l) + 1
	}
	if total > budget && len(out) > 1 {
		last := out[len(out)-1]
		keepLast := strings.HasPrefix(last, "*** WE ROLL BACK")
		room := budget
		if keepLast {
			room -= len(last) + 1
		}
		used, n := 0, 0
		for n < len(out) && used+len(out[n])+1 <= room {
			used += len(out[n]) + 1
			n++
		}
		kept := out[:n:n]
		td.CutBytes = total - used
		if keepLast && n < len(out) {
			td.CutBytes -= len(last) + 1
			kept = append(kept, fmt.Sprintf("[... %d bytes of the deadlock section not shown ...]", td.CutBytes), last)
		} else {
			kept = append(kept, fmt.Sprintf("[... %d bytes of the deadlock section not shown ...]", td.CutBytes))
		}
		out = kept
	}
	td.Lines = out
	return td
}

func formatDeadlock(h header, section string, found bool) string {
	var b strings.Builder
	b.WriteString(formatHeader(h))
	b.WriteByte('\n')
	if !found {
		fmt.Fprintf(&b, "No deadlock has been recorded on this instance since it started (up %s). "+
			"InnoDB keeps only the latest deadlock, in memory, so a restart forgets it.\n", fmtSecs(h.UptimeSeconds))
		return b.String()
	}
	td := trimDeadlock(section, deadlockBudget)
	b.WriteString("Latest detected deadlock (InnoDB keeps only the latest one since the server started")
	if td.DetectedAt != "" {
		fmt.Fprintf(&b, "; detected at %s server local time, system time zone %s", td.DetectedAt, orNone(h.SystemTimeZone))
		if ago, ok := deadlockAgo(td.DetectedAt, h); ok {
			fmt.Fprintf(&b, ", %s before the server time above", fmtSecs(ago))
		}
	}
	b.WriteString("):\n")
	for _, l := range td.Lines {
		b.WriteString(l)
		b.WriteByte('\n')
	}
	if td.DumpLines > 0 {
		fmt.Fprintf(&b, "[%d lines of record contents (hex dumps of the locked rows) were dropped]\n", td.DumpLines)
	}
	return b.String()
}

// deadlockAgo 算死锁发生在多久以前。死锁的时间是服务器的本地时间，只有系统时区是 UTC 时才算得出来。
func deadlockAgo(at string, h header) (int64, bool) {
	if h.SystemTimeZone != "UTC" || h.ServerTime.IsZero() {
		return 0, false
	}
	t, err := time.ParseInLocation(time.DateTime, at, time.UTC)
	if err != nil {
		return 0, false
	}
	d := h.ServerTime.Sub(t)
	if d < 0 {
		return 0, false
	}
	return int64(d / time.Second), true
}
