package mysql

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// 测试数据都是编的：表名、语句、地址都是中性的。

const statusHead = `
=====================================
2026-12-01 10:00:00 0x7f00aa INNODB MONITOR OUTPUT
=====================================
Per second averages calculated from the last 20 seconds
-----------------
BACKGROUND THREAD
-----------------
srv_master_thread loops: 10 srv_active, 0 srv_shutdown, 100 srv_idle
----------
SEMAPHORES
----------
OS WAIT ARRAY INFO: reservation count 5
`

const deadlockBody = `------------------------
LATEST DETECTED DEADLOCK
------------------------
2026-12-01 09:58:30 0x7f00bb
*** (1) TRANSACTION:
TRANSACTION 1001, ACTIVE 3 sec starting index read
mysql tables in use 1, locked 1
LOCK WAIT 3 lock struct(s), heap size 1128, 2 row lock(s)
MySQL thread id 41, OS thread handle 1234, query id 900 10.9.0.1 app_rw updating
UPDATE accounts SET balance = balance - 5
  WHERE id = 2

*** (1) HOLDS THE LOCK(S):
RECORD LOCKS space id 7 page no 4 n bits 72 index PRIMARY of table ` + "`bank`.`accounts`" + ` trx id 1001 lock_mode X locks rec but not gap
Record lock, heap no 2 PHYSICAL RECORD: n_fields 4; compact format; info bits 0
 0: len 8; hex 8000000000000001; asc         ;;
 1: len 6; hex 0000000003e9; asc       ;;
 2: len 7; hex 01000001230151; asc     # Q;;
 3: SQL NULL;

*** (1) WAITING FOR THIS LOCK TO BE GRANTED:
RECORD LOCKS space id 7 page no 4 n bits 72 index PRIMARY of table ` + "`bank`.`accounts`" + ` trx id 1001 lock_mode X locks rec but not gap waiting
Record lock, heap no 3 PHYSICAL RECORD: n_fields 4; compact format; info bits 0
 0: len 8; hex 8000000000000002; asc         ;;
 1: len 6; hex 0000000003ea; asc       ;;

*** (2) TRANSACTION:
TRANSACTION 1002, ACTIVE 2 sec starting index read
mysql tables in use 1, locked 1
LOCK WAIT 3 lock struct(s), heap size 1128, 2 row lock(s)
MySQL thread id 42, OS thread handle 5678, query id 901 10.9.0.2 app_rw updating
UPDATE accounts SET balance = balance + 5 WHERE id = 1

*** (2) HOLDS THE LOCK(S):
RECORD LOCKS space id 7 page no 4 n bits 72 index PRIMARY of table ` + "`bank`.`accounts`" + ` trx id 1002 lock_mode X locks rec but not gap
Record lock, heap no 3 PHYSICAL RECORD: n_fields 4; compact format; info bits 0
 0: len 8; hex 8000000000000002; asc         ;;

*** (2) WAITING FOR THIS LOCK TO BE GRANTED:
RECORD LOCKS space id 7 page no 4 n bits 72 index PRIMARY of table ` + "`bank`.`accounts`" + ` trx id 1002 lock_mode X locks rec but not gap waiting
Record lock, heap no 2 PHYSICAL RECORD: n_fields 4; compact format; info bits 0
 0: len 8; hex 8000000000000001; asc         ;;

*** WE ROLL BACK TRANSACTION (2)
`

const statusTail = `------------
TRANSACTIONS
------------
Trx id counter 1010
History list length 3
---TRANSACTION 1001, ACTIVE 10 sec
--------
FILE I/O
--------
I/O thread 0 state: waiting for completed aio requests
----------------------------
END OF INNODB MONITOR OUTPUT
============================
`

func TestDeadlockSection(t *testing.T) {
	section, found := deadlockSection(statusHead + deadlockBody + statusTail)
	if !found {
		t.Fatal("deadlock section not found")
	}
	if !strings.HasPrefix(section, "2026-12-01 09:58:30") || !strings.HasSuffix(section, "*** WE ROLL BACK TRANSACTION (2)") {
		t.Errorf("section boundaries wrong:\n%s", section)
	}
	if strings.Contains(section, "Trx id counter") || strings.Contains(section, "LATEST DETECTED DEADLOCK") {
		t.Errorf("section leaks into the neighbours:\n%s", section)
	}

	if _, found := deadlockSection(statusHead + statusTail); found {
		t.Error("found a deadlock section in a status without one")
	}
	// 死锁是最后一节（不常见，但不能把结尾的标记带进来）。
	section, found = deadlockSection(statusHead + deadlockBody + "----------------------------\nEND OF INNODB MONITOR OUTPUT\n============================\n")
	if !found || strings.Contains(section, "END OF") || strings.HasSuffix(section, "-") {
		t.Errorf("last section: found=%v\n%s", found, section)
	}
}

func TestTrimDeadlock(t *testing.T) {
	section, _ := deadlockSection(statusHead + deadlockBody + statusTail)
	td := trimDeadlock(section, deadlockBudget)
	text := strings.Join(td.Lines, "\n")
	if td.DetectedAt != "2026-12-01 09:58:30" {
		t.Errorf("detected at = %q", td.DetectedAt)
	}
	for _, want := range []string{
		"*** (1) TRANSACTION:", "TRANSACTION 1001, ACTIVE 3 sec", "MySQL thread id 41, OS thread handle 1234, query id 900 10.9.0.1 app_rw updating",
		"statement: UPDATE accounts SET balance = balance - 5 WHERE id = 2", // 两行的语句并成一行
		"index PRIMARY of table `bank`.`accounts`", "lock_mode X locks rec but not gap waiting",
		"*** (2) WAITING FOR THIS LOCK TO BE GRANTED:", "*** WE ROLL BACK TRANSACTION (2)",
		"[record contents of 1 locked records: 5 lines of hex dump dropped]",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in:\n%s", want, text)
		}
	}
	for _, gone := range []string{"hex 8000", "SQL NULL", "PHYSICAL RECORD"} {
		if strings.Contains(text, gone) {
			t.Errorf("%q was not dropped:\n%s", gone, text)
		}
	}
	// 1 号事务拿着的锁 1 行头 + 4 行转储，等的 1+2，2 号的 1+1、1+1。
	if td.DumpLines != 5+3+2+2 {
		t.Errorf("dump lines = %d", td.DumpLines)
	}
	if td.CutBytes != 0 {
		t.Errorf("cut %d bytes of a small section", td.CutBytes)
	}
}

func TestTrimDeadlockLongStatement(t *testing.T) {
	long := "UPDATE t1 SET v = '" + strings.Repeat("x", 2000) + "' WHERE id = 1"
	section := "2026-12-01 09:58:30 0x1\n*** (1) TRANSACTION:\nTRANSACTION 5, ACTIVE 1 sec\n" +
		"MySQL thread id 7, OS thread handle 8, query id 9 localhost root updating\n" + long + "\n\n*** WE ROLL BACK TRANSACTION (1)"
	td := trimDeadlock(section, deadlockBudget)
	var stmt string
	for _, l := range td.Lines {
		if s, ok := strings.CutPrefix(l, "statement: "); ok {
			stmt = s
		}
	}
	if !strings.HasPrefix(stmt, "UPDATE t1 SET v = 'xxx") || !strings.Contains(stmt, "… [+") || len(stmt) > deadlockStmtBytes+30 {
		t.Errorf("statement not cut to about %d bytes (%d): %s", deadlockStmtBytes, len(stmt), stmt)
	}
}

func TestTrimDeadlockBudget(t *testing.T) {
	// 很多把锁：超过上限时留开头，丢的字节数写明，最后的 WE ROLL BACK 留着。
	var b strings.Builder
	b.WriteString("2026-12-01 09:58:30 0x1\n*** (1) TRANSACTION:\nTRANSACTION 5, ACTIVE 1 sec\n")
	for i := range 200 {
		fmt.Fprintf(&b, "RECORD LOCKS space id 7 page no %d n bits 72 index idx_k of table `db1`.`t1` trx id 5 lock_mode X\n", i)
	}
	b.WriteString("*** WE ROLL BACK TRANSACTION (1)")
	td := trimDeadlock(b.String(), 2048)
	text := strings.Join(td.Lines, "\n")
	if len(text) > 2048+100 {
		t.Errorf("trimmed to %d bytes, budget 2048", len(text))
	}
	if td.CutBytes <= 0 || !strings.Contains(text, fmt.Sprintf("[... %d bytes of the deadlock section not shown ...]", td.CutBytes)) {
		t.Errorf("cut bytes %d not stated:\n%s", td.CutBytes, text)
	}
	if !strings.HasSuffix(text, "*** WE ROLL BACK TRANSACTION (1)") || !strings.HasPrefix(text, "*** (1) TRANSACTION:") {
		t.Errorf("head or the rollback line lost:\n%s", text)
	}
}

func TestFormatDeadlock(t *testing.T) {
	h := header{Instance: "db-a", ServerTime: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), UptimeSeconds: 7200, SystemTimeZone: "UTC"}
	section, _ := deadlockSection(statusHead + deadlockBody + statusTail)
	text := formatDeadlock(h, section, true)
	for _, want := range []string{
		"MySQL instance db-a: primary (read_only=OFF), server time 2026-12-01T10:00:00Z, up 2h00m.",
		"detected at 2026-12-01 09:58:30 server local time, system time zone UTC, 1m30s before the server time above",
		"[12 lines of record contents (hex dumps of the locked rows) were dropped]",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("missing %q in:\n%s", want, text)
		}
	}
	// 系统时区不是 UTC 时不算多久以前。
	h.SystemTimeZone = "CST"
	if text := formatDeadlock(h, section, true); strings.Contains(text, "before the server time") {
		t.Errorf("computed the age in a non-UTC zone:\n%s", text)
	}

	none := formatDeadlock(h, "", false)
	if !strings.Contains(none, "No deadlock has been recorded on this instance since it started (up 2h00m)") ||
		!strings.Contains(none, "a restart forgets it") {
		t.Errorf("no deadlock:\n%s", none)
	}
}

// 一把锁锁住好几条记录时，转储之间隔着空行，合成一个说明，写明几条记录。
func TestTrimDeadlockManyRecords(t *testing.T) {
	var b strings.Builder
	b.WriteString("2026-12-01 09:58:30 0x1\n*** (1) HOLDS THE LOCK(S):\n")
	b.WriteString("RECORD LOCKS space id 7 page no 4 n bits 72 index idx_k of table `db1`.`t1` trx id 5 lock_mode X\n")
	for i := range 4 {
		fmt.Fprintf(&b, "Record lock, heap no %d PHYSICAL RECORD: n_fields 2; compact format; info bits 0\n", i+2)
		fmt.Fprintf(&b, " 0: len 4; hex 8000000%d; asc     ;;\n 1: len 4; hex 8000000%d; asc     ;;\n\n", i, i)
	}
	b.WriteString("*** WE ROLL BACK TRANSACTION (1)")
	td := trimDeadlock(b.String(), deadlockBudget)
	text := strings.Join(td.Lines, "\n")
	if strings.Count(text, "[record contents") != 1 || !strings.Contains(text, "[record contents of 4 locked records: 12 lines of hex dump dropped]") {
		t.Errorf("records not merged into one note:\n%s", text)
	}
}
