package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// 这个文件是写死的语句和把结果读成行。语句里没有任何占位符，也不拼接任何外来的字符串。
// 表和列按 MySQL 9.7.4 核对过；只用 PROCESS、REPLICATION CLIENT 和 performance_schema 的 SELECT 权限。

// header 是每种视图开头那一行的内容。
type header struct {
	Instance string `json:"instance"`
	// Hostname 是服务器自己报的主机名，在集群里就是 Pod 名。
	Hostname       string    `json:"hostname"`
	ReadOnly       bool      `json:"read_only"`
	SuperReadOnly  bool      `json:"super_read_only"`
	ServerTime     time.Time `json:"server_time_utc"`
	UptimeSeconds  int64     `json:"uptime_seconds"`
	MaxConnections int64     `json:"max_connections"`
	SystemTimeZone string    `json:"system_time_zone"`
	// ConnectionID 是自己这个会话，视图里去掉它。
	ConnectionID int64 `json:"connection_id"`
}

const headerQuery = `SELECT @@global.read_only, @@global.super_read_only, UTC_TIMESTAMP(), CONNECTION_ID(),
  @@global.max_connections, @@global.system_time_zone, @@hostname,
  (SELECT VARIABLE_VALUE FROM performance_schema.global_status WHERE VARIABLE_NAME = 'Uptime')`

func queryHeader(ctx context.Context, conn *sql.Conn) (header, error) {
	var h header
	var now string
	var uptime sql.NullInt64
	if err := conn.QueryRowContext(ctx, headerQuery).Scan(
		&h.ReadOnly, &h.SuperReadOnly, &now, &h.ConnectionID, &h.MaxConnections, &h.SystemTimeZone, &h.Hostname, &uptime,
	); err != nil {
		return header{}, fmt.Errorf("instance header: %w", err)
	}
	h.UptimeSeconds = uptime.Int64
	t, err := time.ParseInLocation(time.DateTime, now, time.UTC)
	if err != nil {
		return header{}, fmt.Errorf("parse server time %q: %w", now, err)
	}
	h.ServerTime = t
	return h, nil
}

// session 是 processlist 的一行，带着它当前（或最后一条）语句的摘要。
type session struct {
	ID      int64  `json:"id"`
	User    string `json:"user"`
	Host    string `json:"host"`
	DB      string `json:"db,omitzero"`
	Command string `json:"command"`
	Seconds int64  `json:"seconds"`
	State   string `json:"state,omitzero"`
	Digest  string `json:"digest,omitzero"`
	// Running 为真时 Digest 是正在执行的语句，否则是这个会话执行完的最后一条。
	Running bool `json:"running"`
}

// 语句摘要只取最外层（NESTING_EVENT_LEVEL = 0）：存储过程里的语句会多出几行。
const sessionsQuery = `SELECT p.ID, p.USER, p.HOST, p.DB, p.COMMAND, p.TIME, p.STATE, s.DIGEST_TEXT, s.EVENT_ID IS NOT NULL AND s.END_EVENT_ID IS NULL
FROM performance_schema.processlist p
LEFT JOIN performance_schema.threads t ON t.PROCESSLIST_ID = p.ID
LEFT JOIN performance_schema.events_statements_current s ON s.THREAD_ID = t.THREAD_ID AND s.NESTING_EVENT_LEVEL = 0`

func querySessions(ctx context.Context, conn *sql.Conn) ([]session, error) {
	rows, err := conn.QueryContext(ctx, sessionsQuery)
	if err != nil {
		return nil, fmt.Errorf("sessions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []session
	for rows.Next() {
		var s session
		var user, host, db, state, digest sql.NullString
		var secs sql.NullInt64
		var running sql.NullBool
		if err := rows.Scan(&s.ID, &user, &host, &db, &s.Command, &secs, &state, &digest, &running); err != nil {
			return nil, fmt.Errorf("sessions: %w", err)
		}
		s.User, s.Host, s.DB, s.State, s.Digest = user.String, host.String, db.String, state.String, digest.String
		s.Seconds, s.Running = secs.Int64, running.Bool
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("sessions: %w", err)
	}
	return out, nil
}

// transaction 是 INNODB_TRX 的一行，带着它所属的会话。
type transaction struct {
	TrxID        string `json:"trx_id"`
	State        string `json:"state"`
	AgeSeconds   int64  `json:"age_seconds"`
	WaitSeconds  *int64 `json:"wait_seconds,omitzero"`
	RowsLocked   int64  `json:"rows_locked"`
	RowsModified int64  `json:"rows_modified"`
	// Session 为 nil 时找不到会话（XA 的已准备事务、刚断开的连接）。
	Session *session `json:"session,omitzero"`
}

const transactionsQuery = `SELECT x.trx_id, x.trx_state, TIMESTAMPDIFF(SECOND, x.trx_started, NOW()),
  TIMESTAMPDIFF(SECOND, x.trx_wait_started, NOW()), x.trx_rows_locked, x.trx_rows_modified, x.trx_mysql_thread_id,
  p.ID, p.USER, p.HOST, p.DB, p.COMMAND, p.TIME, p.STATE, s.DIGEST_TEXT, s.EVENT_ID IS NOT NULL AND s.END_EVENT_ID IS NULL
FROM information_schema.INNODB_TRX x
LEFT JOIN performance_schema.processlist p ON p.ID = x.trx_mysql_thread_id
LEFT JOIN performance_schema.threads t ON t.PROCESSLIST_ID = x.trx_mysql_thread_id
LEFT JOIN performance_schema.events_statements_current s ON s.THREAD_ID = t.THREAD_ID AND s.NESTING_EVENT_LEVEL = 0
ORDER BY x.trx_started, x.trx_id`

func queryTransactions(ctx context.Context, conn *sql.Conn) ([]transaction, error) {
	rows, err := conn.QueryContext(ctx, transactionsQuery)
	if err != nil {
		return nil, fmt.Errorf("transactions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []transaction
	for rows.Next() {
		var x transaction
		var age, wait, threadID sql.NullInt64
		var ps nullSession
		if err := rows.Scan(&x.TrxID, &x.State, &age, &wait, &x.RowsLocked, &x.RowsModified, &threadID,
			&ps.id, &ps.user, &ps.host, &ps.db, &ps.command, &ps.secs, &ps.state, &ps.digest, &ps.running); err != nil {
			return nil, fmt.Errorf("transactions: %w", err)
		}
		x.AgeSeconds = age.Int64
		if wait.Valid {
			x.WaitSeconds = &wait.Int64
		}
		x.Session = ps.session()
		out = append(out, x)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("transactions: %w", err)
	}
	return out, nil
}

// nullSession 是左联出来、可能整行为空的会话列。
type nullSession struct {
	id                                     sql.NullInt64
	user, host, db, command, state, digest sql.NullString
	secs                                   sql.NullInt64
	running                                sql.NullBool
}

func (n nullSession) session() *session {
	if !n.id.Valid {
		return nil
	}
	return &session{
		ID: n.id.Int64, User: n.user.String, Host: n.host.String, DB: n.db.String, Command: n.command.String,
		Seconds: n.secs.Int64, State: n.state.String, Digest: n.digest.String, Running: n.running.Bool,
	}
}

// lockWait 是一对“等的一方 → 拿着的一方”。
type lockWait struct {
	Schema   string   `json:"schema"`
	Table    string   `json:"table"`
	Index    string   `json:"index,omitzero"`
	LockType string   `json:"lock_type"`
	WantMode string   `json:"want_mode"`
	WantData string   `json:"want_data,omitzero"`
	HoldMode string   `json:"hold_mode"`
	WaitTrx  string   `json:"waiting_trx"`
	HoldTrx  string   `json:"blocking_trx"`
	WaitSecs *int64   `json:"waiting_seconds,omitzero"`
	HoldAge  *int64   `json:"blocking_trx_age_seconds,omitzero"`
	Waiting  *session `json:"waiting_session,omitzero"`
	Blocking *session `json:"blocking_session,omitzero"`
}

const lockWaitsQuery = `SELECT w.REQUESTING_ENGINE_TRANSACTION_ID, w.BLOCKING_ENGINE_TRANSACTION_ID,
  rl.OBJECT_SCHEMA, rl.OBJECT_NAME, rl.INDEX_NAME, rl.LOCK_TYPE, rl.LOCK_MODE, rl.LOCK_DATA, bl.LOCK_MODE,
  TIMESTAMPDIFF(SECOND, rx.trx_wait_started, NOW()), TIMESTAMPDIFF(SECOND, bx.trx_started, NOW()),
  rp.ID, rp.USER, rp.HOST, rp.DB, rp.COMMAND, rp.TIME, rp.STATE, rs.DIGEST_TEXT, rs.EVENT_ID IS NOT NULL AND rs.END_EVENT_ID IS NULL,
  bp.ID, bp.USER, bp.HOST, bp.DB, bp.COMMAND, bp.TIME, bp.STATE, bs.DIGEST_TEXT, bs.EVENT_ID IS NOT NULL AND bs.END_EVENT_ID IS NULL
FROM performance_schema.data_lock_waits w
JOIN performance_schema.data_locks rl ON rl.ENGINE = w.ENGINE AND rl.ENGINE_LOCK_ID = w.REQUESTING_ENGINE_LOCK_ID
JOIN performance_schema.data_locks bl ON bl.ENGINE = w.ENGINE AND bl.ENGINE_LOCK_ID = w.BLOCKING_ENGINE_LOCK_ID
LEFT JOIN information_schema.INNODB_TRX rx ON rx.trx_id = w.REQUESTING_ENGINE_TRANSACTION_ID
LEFT JOIN information_schema.INNODB_TRX bx ON bx.trx_id = w.BLOCKING_ENGINE_TRANSACTION_ID
LEFT JOIN performance_schema.threads rt ON rt.THREAD_ID = w.REQUESTING_THREAD_ID
LEFT JOIN performance_schema.threads bt ON bt.THREAD_ID = w.BLOCKING_THREAD_ID
LEFT JOIN performance_schema.processlist rp ON rp.ID = rt.PROCESSLIST_ID
LEFT JOIN performance_schema.processlist bp ON bp.ID = bt.PROCESSLIST_ID
LEFT JOIN performance_schema.events_statements_current rs ON rs.THREAD_ID = w.REQUESTING_THREAD_ID AND rs.NESTING_EVENT_LEVEL = 0
LEFT JOIN performance_schema.events_statements_current bs ON bs.THREAD_ID = w.BLOCKING_THREAD_ID AND bs.NESTING_EVENT_LEVEL = 0`

func queryLockWaits(ctx context.Context, conn *sql.Conn) ([]lockWait, error) {
	rows, err := conn.QueryContext(ctx, lockWaitsQuery)
	if err != nil {
		return nil, fmt.Errorf("lock waits: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []lockWait
	for rows.Next() {
		var w lockWait
		var schema, table, index, data sql.NullString
		var waitSecs, holdAge sql.NullInt64
		var rp, bp nullSession
		if err := rows.Scan(&w.WaitTrx, &w.HoldTrx, &schema, &table, &index, &w.LockType, &w.WantMode, &data, &w.HoldMode,
			&waitSecs, &holdAge,
			&rp.id, &rp.user, &rp.host, &rp.db, &rp.command, &rp.secs, &rp.state, &rp.digest, &rp.running,
			&bp.id, &bp.user, &bp.host, &bp.db, &bp.command, &bp.secs, &bp.state, &bp.digest, &bp.running); err != nil {
			return nil, fmt.Errorf("lock waits: %w", err)
		}
		w.Schema, w.Table, w.Index, w.WantData = schema.String, table.String, index.String, data.String
		if waitSecs.Valid {
			w.WaitSecs = &waitSecs.Int64
		}
		if holdAge.Valid {
			w.HoldAge = &holdAge.Int64
		}
		w.Waiting, w.Blocking = rp.session(), bp.session()
		out = append(out, w)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("lock waits: %w", err)
	}
	return out, nil
}

// queryInnoDBStatus 返回 SHOW ENGINE INNODB STATUS 的正文（Status 列）。
func queryInnoDBStatus(ctx context.Context, conn *sql.Conn) (string, error) {
	var typ, name, status string
	if err := conn.QueryRowContext(ctx, "SHOW ENGINE INNODB STATUS").Scan(&typ, &name, &status); err != nil {
		return "", fmt.Errorf("innodb status: %w", err)
	}
	return status, nil
}

// replication 是复制视图查到的东西。
type replication struct {
	// Channels 是 SHOW REPLICA STATUS 的每一行（每个复制通道一行），列名 → 值。主库上为空。
	Channels []map[string]string `json:"channels,omitzero"`
	// Dumps 是 binlog dump 的会话：连着这个实例的从库（以及 CDC 这类按复制协议读 binlog 的客户端）。
	Dumps []session `json:"dumps,omitzero"`
	// BinaryLog 是 SHOW BINARY LOG STATUS 的那一行；没有开 binlog 时为空。
	BinaryLog map[string]string `json:"binary_log,omitzero"`
}

const dumpsQuery = `SELECT ID, USER, HOST, COMMAND, TIME, STATE FROM performance_schema.processlist
WHERE COMMAND IN ('Binlog Dump', 'Binlog Dump GTID') ORDER BY ID`

func queryReplication(ctx context.Context, conn *sql.Conn) (replication, error) {
	var rep replication
	var err error
	if rep.Channels, err = queryMaps(ctx, conn, "SHOW REPLICA STATUS"); err != nil {
		return replication{}, fmt.Errorf("replica status: %w", err)
	}
	if len(rep.Channels) > 0 {
		return rep, nil
	}
	rows, err := conn.QueryContext(ctx, dumpsQuery)
	if err != nil {
		return replication{}, fmt.Errorf("binlog dump sessions: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var s session
		var user, host, state sql.NullString
		if err := rows.Scan(&s.ID, &user, &host, &s.Command, &s.Seconds, &state); err != nil {
			return replication{}, fmt.Errorf("binlog dump sessions: %w", err)
		}
		s.User, s.Host, s.State = user.String, host.String, state.String
		rep.Dumps = append(rep.Dumps, s)
	}
	if err := rows.Err(); err != nil {
		return replication{}, fmt.Errorf("binlog dump sessions: %w", err)
	}
	logs, err := queryMaps(ctx, conn, "SHOW BINARY LOG STATUS")
	if err != nil {
		return replication{}, fmt.Errorf("binary log status: %w", err)
	}
	if len(logs) > 0 {
		rep.BinaryLog = logs[0]
	}
	return rep, nil
}

// queryMaps 把列不固定的结果（SHOW 语句）读成 列名 → 值。NULL 读成空串。
func queryMaps(ctx context.Context, conn *sql.Conn, query string) ([]map[string]string, error) {
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out []map[string]string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		m := make(map[string]string, len(cols))
		for i, c := range cols {
			m[c] = strings.TrimSpace(vals[i].String)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}
