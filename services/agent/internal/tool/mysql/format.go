package mysql

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/tool"
)

// 这个文件把查出来的行写成给模型看的文本，都是纯函数。

const (
	// maxRows 是会话、事务、锁等待每种最多列几条。
	maxRows = 30
	// maxGroups 是按用户和来源地址的连接数最多列几组。
	maxGroups = 20
	// digestBytes 是一条语句摘要的上限。
	digestBytes = 200
	// lockDataBytes 是锁住的记录（LOCK_DATA）的上限。
	lockDataBytes = 60
	// gtidBytes 是 GTID 集的上限。
	gtidBytes = 200
	// errorBytes 是复制错误信息的上限。
	errorBytes = 300
)

// formatHeader 是每种视图开头的一行。
func formatHeader(h header) string {
	role := "primary (read_only=OFF)"
	if h.ReadOnly {
		role = fmt.Sprintf("replica or read-only (read_only=ON, super_read_only=%s)", onOff(h.SuperReadOnly))
	}
	return fmt.Sprintf("MySQL instance %s: %s, server time %s, up %s.",
		h.Instance, role, h.ServerTime.UTC().Format(time.RFC3339), fmtSecs(h.UptimeSeconds))
}

func onOff(b bool) string {
	if b {
		return "ON"
	}
	return "OFF"
}

// fmtSecs 把秒数写成 45s、12m30s、3h05m、2d04h 这样。
func fmtSecs(n int64) string {
	switch {
	case n < 0:
		return "?"
	case n < 60:
		return strconv.FormatInt(n, 10) + "s"
	case n < 3600:
		return fmt.Sprintf("%dm%02ds", n/60, n%60)
	case n < 86400:
		return fmt.Sprintf("%dh%02dm", n/3600, n%3600/60)
	}
	return fmt.Sprintf("%dd%02dh", n/86400, n%86400/3600)
}

// stripPort 去掉 processlist 的 HOST 里的端口（10.1.2.3:54321 → 10.1.2.3）。localhost 这类没有端口的原样返回。
func stripPort(host string) string {
	i := strings.LastIndexByte(host, ':')
	if i < 0 || i == len(host)-1 {
		return host
	}
	for _, c := range host[i+1:] {
		if c < '0' || c > '9' {
			return host
		}
	}
	return host[:i]
}

// internal 是不算客户端连接的线程：守护线程（事件调度器）和复制自己的线程。
func internal(s session) bool {
	return s.Command == "Daemon" || s.User == "system user"
}

func binlogDump(s session) bool {
	return strings.HasPrefix(s.Command, "Binlog Dump")
}

// who 是 “会话 88 app@10.1.2.3 db=shop”。
func who(s *session) string {
	if s == nil {
		return "no session (the connection is gone, or an XA transaction is prepared)"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "session %d %s@%s", s.ID, s.User, stripPort(s.Host))
	if s.DB != "" {
		fmt.Fprintf(&b, " db=%s", s.DB)
	}
	return b.String()
}

// doing 是 “Query for 12s state="updating"”。
func doing(s *session) string {
	if s == nil {
		return ""
	}
	out := fmt.Sprintf("%s for %s", s.Command, fmtSecs(s.Seconds))
	if s.State != "" {
		out += fmt.Sprintf(" state=%q", s.State)
	}
	return out
}

// statement 是语句摘要那一行：正在执行的叫 current，执行完的叫 last。
func statement(s *session) string {
	if s == nil {
		return ""
	}
	if s.Digest == "" {
		return "statement: (no digest recorded)"
	}
	kind := "last statement"
	if s.Running {
		kind = "current statement"
	}
	return kind + ": " + cut(s.Digest, digestBytes)
}

// idleInTrx 是空闲着拿着事务不提交的会话。
func idleInTrx(s *session) bool {
	return s != nil && s.Command == "Sleep"
}

const idleMark = "  << IDLE IN TRANSACTION"

func formatSessions(h header, rows []session) string {
	var b strings.Builder
	b.WriteString(formatHeader(h))
	b.WriteByte('\n')

	type group struct {
		key          string
		n, executing int
	}
	groups := map[string]*group{}
	total := 0
	var active []session
	for _, s := range rows {
		if internal(s) {
			continue
		}
		total++
		key := s.User + "@" + stripPort(s.Host)
		g := groups[key]
		if g == nil {
			g = &group{key: key}
			groups[key] = g
		}
		g.n++
		if s.Command != "Sleep" && !binlogDump(s) && s.ID != h.ConnectionID {
			g.executing++
			active = append(active, s)
		}
	}
	fmt.Fprintf(&b, "Connections: %d of max_connections %d (all client sessions, idle ones included, this diagnosis connection too).\n", total, h.MaxConnections)
	list := make([]*group, 0, len(groups))
	for _, g := range groups {
		list = append(list, g)
	}
	slices.SortFunc(list, func(x, y *group) int {
		return cmp.Or(cmp.Compare(y.n, x.n), cmp.Compare(x.key, y.key))
	})
	b.WriteString("By user@client address: connections (executing now):\n")
	for _, g := range list[:min(len(list), maxGroups)] {
		fmt.Fprintf(&b, "  %s: %d (%d)\n", g.key, g.n, g.executing)
	}
	if len(list) > maxGroups {
		fmt.Fprintf(&b, "  [%d more user@client pairs not shown]\n", len(list)-maxGroups)
	}

	slices.SortStableFunc(active, func(x, y session) int {
		return cmp.Or(cmp.Compare(y.Seconds, x.Seconds), cmp.Compare(x.ID, y.ID))
	})
	if len(active) == 0 {
		b.WriteString("Executing sessions: none, every client session is idle (Sleep).\n")
		return b.String()
	}
	fmt.Fprintf(&b, "Executing sessions (not Sleep; daemon, replication and binlog dump threads and this connection left out): %d, longest first:\n", len(active))
	for _, s := range active[:min(len(active), maxRows)] {
		fmt.Fprintf(&b, "- %s %s\n    %s\n", who(&s), doing(&s), statement(&s))
	}
	if len(active) > maxRows {
		fmt.Fprintf(&b, "[showing the %d longest of %d executing sessions]\n", maxRows, len(active))
	}
	return b.String()
}

func formatTransactions(h header, rows []transaction) string {
	var b strings.Builder
	b.WriteString(formatHeader(h))
	b.WriteByte('\n')
	rows = slices.DeleteFunc(slices.Clone(rows), func(x transaction) bool {
		return x.Session != nil && x.Session.ID == h.ConnectionID
	})
	if len(rows) == 0 {
		b.WriteString("No open InnoDB transactions right now.\n")
		return b.String()
	}
	idle := 0
	for _, x := range rows {
		if idleInTrx(x.Session) {
			idle++
		}
	}
	fmt.Fprintf(&b, "Open InnoDB transactions: %d, oldest first.", len(rows))
	if idle > 0 {
		fmt.Fprintf(&b, " %d IDLE IN TRANSACTION: the session is idle (Sleep) while its transaction stays open, "+
			"so it keeps every lock it took until it commits, rolls back or disconnects.", idle)
	}
	b.WriteByte('\n')
	for _, x := range rows[:min(len(rows), maxRows)] {
		state := x.State
		if x.WaitSeconds != nil {
			state += fmt.Sprintf(" (waiting %s for a lock)", fmtSecs(*x.WaitSeconds))
		}
		fmt.Fprintf(&b, "- trx %s open %s, %s, %d rows locked, %d rows modified; %s", x.TrxID, fmtSecs(x.AgeSeconds), state,
			x.RowsLocked, x.RowsModified, who(x.Session))
		if x.Session != nil {
			fmt.Fprintf(&b, ", %s", doing(x.Session))
		}
		if idleInTrx(x.Session) {
			b.WriteString(idleMark)
		}
		b.WriteByte('\n')
		if x.Session != nil {
			fmt.Fprintf(&b, "    %s\n", statement(x.Session))
		}
	}
	if len(rows) > maxRows {
		fmt.Fprintf(&b, "[showing the oldest %d of %d open transactions]\n", maxRows, len(rows))
	}
	return b.String()
}

func formatLockWaits(h header, rows []lockWait) string {
	var b strings.Builder
	b.WriteString(formatHeader(h))
	b.WriteByte('\n')
	if len(rows) == 0 {
		b.WriteString("No lock waits right now. This is a snapshot of this moment: waits that already ended or timed out are not shown. " +
			"Look at the transactions view for long-open or idle transactions and at the deadlock view for the latest deadlock.\n")
		return b.String()
	}
	// 按拿着锁的事务归并，挡住的多的在前，同样多的事务开得久的在前。
	type holder struct {
		trx   string
		waits []lockWait
	}
	byTrx := map[string]*holder{}
	waiting := map[string]bool{}
	var holders []*holder
	for _, w := range rows {
		waiting[w.WaitTrx] = true
		hd := byTrx[w.HoldTrx]
		if hd == nil {
			hd = &holder{trx: w.HoldTrx}
			byTrx[w.HoldTrx] = hd
			holders = append(holders, hd)
		}
		hd.waits = append(hd.waits, w)
	}
	age := func(hd *holder) int64 {
		if a := hd.waits[0].HoldAge; a != nil {
			return *a
		}
		return -1
	}
	slices.SortStableFunc(holders, func(x, y *holder) int {
		return cmp.Or(cmp.Compare(len(y.waits), len(x.waits)), cmp.Compare(age(y), age(x)), cmp.Compare(x.trx, y.trx))
	})
	fmt.Fprintf(&b, "Lock waits right now: %d (waiter, holder) pairs; %d transactions hold locks that others wait for. A snapshot of this moment.\n",
		len(rows), len(holders))

	shown := 0
	for _, hd := range holders {
		if shown >= maxRows {
			break
		}
		first := hd.waits[0]
		fmt.Fprintf(&b, "Holder trx %s", hd.trx)
		if first.HoldAge != nil {
			fmt.Fprintf(&b, " (open %s)", fmtSecs(*first.HoldAge))
		}
		fmt.Fprintf(&b, ", %s", who(first.Blocking))
		if first.Blocking != nil {
			fmt.Fprintf(&b, ", %s", doing(first.Blocking))
		}
		if idleInTrx(first.Blocking) {
			b.WriteString(idleMark)
		}
		if waiting[hd.trx] {
			b.WriteString("  (itself waiting for a lock: see where it is a waiter)")
		}
		fmt.Fprintf(&b, "; blocks %d:\n", len(hd.waits))
		if first.Blocking != nil {
			fmt.Fprintf(&b, "    holder's %s\n", statement(first.Blocking))
		}
		for _, w := range hd.waits {
			if shown >= maxRows {
				break
			}
			shown++
			fmt.Fprintf(&b, "  - waiter trx %s, %s", w.WaitTrx, who(w.Waiting))
			if w.Waiting != nil {
				fmt.Fprintf(&b, ", %s", w.Waiting.Command)
			}
			if w.WaitSecs != nil {
				fmt.Fprintf(&b, ", waiting %s", fmtSecs(*w.WaitSecs))
			}
			fmt.Fprintf(&b, "\n      lock on %s", lockTarget(w))
			fmt.Fprintf(&b, ": wants %s %s, holder has %s", w.LockType, w.WantMode, w.HoldMode)
			if w.WantData != "" {
				fmt.Fprintf(&b, ", record %s", cut(w.WantData, lockDataBytes))
			}
			b.WriteByte('\n')
			if w.Waiting != nil {
				fmt.Fprintf(&b, "      waiter's %s\n", statement(w.Waiting))
			}
		}
	}
	if len(rows) > shown {
		fmt.Fprintf(&b, "[showing %d of %d pairs]\n", shown, len(rows))
	}
	return b.String()
}

func lockTarget(w lockWait) string {
	t := fmt.Sprintf("`%s`.`%s`", w.Schema, w.Table)
	if w.Index != "" {
		t += " index " + w.Index
	}
	return t
}

// 复制视图从 SHOW REPLICA STATUS 里挑的列。
const (
	colSourceHost  = "Source_Host"
	colSourcePort  = "Source_Port"
	colChannel     = "Channel_Name"
	colIORunning   = "Replica_IO_Running"
	colSQLRunning  = "Replica_SQL_Running"
	colBehind      = "Seconds_Behind_Source"
	colSQLState    = "Replica_SQL_Running_State"
	colIOErrno     = "Last_IO_Errno"
	colIOError     = "Last_IO_Error"
	colIOErrorAt   = "Last_IO_Error_Timestamp"
	colSQLErrno    = "Last_SQL_Errno"
	colSQLError    = "Last_SQL_Error"
	colSQLErrorAt  = "Last_SQL_Error_Timestamp"
	colRetrieved   = "Retrieved_Gtid_Set"
	colExecuted    = "Executed_Gtid_Set"
	colBinlogFile  = "File"
	colBinlogExecd = "Executed_Gtid_Set"
)

func formatReplication(h header, rep replication) string {
	var b strings.Builder
	b.WriteString(formatHeader(h))
	b.WriteByte('\n')
	if len(rep.Channels) > 0 {
		fmt.Fprintf(&b, "This instance is a replica (%d replication channel(s)).\n", len(rep.Channels))
		for _, c := range rep.Channels {
			fmt.Fprintf(&b, "Channel %q from source %s:%s\n", c[colChannel], c[colSourceHost], c[colSourcePort])
			behind := c[colBehind]
			if behind == "" {
				behind = "NULL (unknown: the SQL thread is not running, or the IO thread is not connected)"
			}
			fmt.Fprintf(&b, "  IO thread running: %s; SQL thread running: %s; seconds behind source: %s\n", c[colIORunning], c[colSQLRunning], behind)
			if st := c[colSQLState]; st != "" {
				fmt.Fprintf(&b, "  SQL thread state: %s\n", st)
			}
			fmt.Fprintf(&b, "  last IO error: %s\n", replError(c[colIOErrno], c[colIOError], c[colIOErrorAt]))
			fmt.Fprintf(&b, "  last SQL error: %s\n", replError(c[colSQLErrno], c[colSQLError], c[colSQLErrorAt]))
			fmt.Fprintf(&b, "  retrieved GTID set: %s\n", orNone(cut(c[colRetrieved], gtidBytes)))
			fmt.Fprintf(&b, "  executed GTID set: %s\n", orNone(cut(c[colExecuted], gtidBytes)))
		}
		return b.String()
	}
	b.WriteString("This instance is not a replica (SHOW REPLICA STATUS is empty).\n")
	fmt.Fprintf(&b, "Binlog dump sessions (connected replicas, and other binlog readers such as CDC): %d\n", len(rep.Dumps))
	for _, s := range rep.Dumps[:min(len(rep.Dumps), maxRows)] {
		fmt.Fprintf(&b, "- session %d %s@%s, %s for %s", s.ID, s.User, stripPort(s.Host), s.Command, fmtSecs(s.Seconds))
		if s.State != "" {
			fmt.Fprintf(&b, ", state %q", s.State)
		}
		b.WriteByte('\n')
	}
	if len(rep.Dumps) > maxRows {
		fmt.Fprintf(&b, "[showing %d of %d]\n", maxRows, len(rep.Dumps))
	}
	if rep.BinaryLog != nil {
		fmt.Fprintf(&b, "Binary log: current file %s; executed GTID set: %s\n",
			orNone(rep.BinaryLog[colBinlogFile]), orNone(cut(rep.BinaryLog[colBinlogExecd], gtidBytes)))
	}
	return b.String()
}

func replError(errno, msg, at string) string {
	if errno == "" || errno == "0" {
		return "none"
	}
	out := "error " + errno
	if at != "" {
		out += " at " + at
	}
	return out + ": " + cut(scrubAccount(msg), errorBytes)
}

func orNone(s string) string {
	if s == "" {
		return "(none)"
	}
	return s
}

// scrubAccount 只去掉 'user'@'host'：复制的错误信息里源的地址是有用的线索，留着。
func scrubAccount(s string) string {
	return accountRef.ReplaceAllString(s, "the replication account")
}

// oneLine 把多行文本压成一行并截到 maxBytes。
func oneLine(s string, maxBytes int) string {
	return cut(s, maxBytes)
}

// cut 把空白压成一个空格，截到 maxBytes 以内（不切断 UTF-8 字符），截了就写明多少。
func cut(s string, maxBytes int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= maxBytes {
		return s
	}
	lines, _ := tool.TrimLines([]string{s}, 1, maxBytes, false)
	return lines[0]
}
