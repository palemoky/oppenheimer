// Package dispatch 是派单：订单付款后在门店附近找一个空闲的骑手，占上他，等他接单；
// 不接就改派，到总时限没人接就置为失败（设计文档 10b 第 5 节，ADR-0064）。
//
// 本文件是 SQL 层，也是一致性所在的地方。两条不变量：
//
//  1. 一个骑手同一时刻最多有一个进行中的派单。骑手的占用是 riders.current_order_id 上的条件更新
//     （WHERE current_order_id IS NULL），和派单的状态转换在同一个事务里。
//  2. 派单的每一次转换都带前置条件（状态和轮次）。两个互斥的转换（超时改派和骑手接单）同时发生时，
//     数据库保证只有一个成功。
//
// 锁的顺序固定为“先派单的行，后骑手的行”，所有事务都一样，所以不会互相死锁。
package dispatch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/palemoky/oppenheimer/api/eventx"
	eventv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/event/v1"
	"github.com/palemoky/oppenheimer/pkg/mysqlx"
	"github.com/palemoky/oppenheimer/pkg/outbox"
	"github.com/palemoky/oppenheimer/services/location/internal/geo"
)

// Status 是派单的状态，数值和 dispatches.status 一致。
type Status int8

// 派单的状态。PENDING 和 OFFERED 之间可以来回（改派），其余只往前走；DELIVERED、FAILED 是终态。
const (
	StatusPending   Status = 1 // 等着找骑手
	StatusOffered   Status = 2 // 派给了一个骑手，等他接
	StatusAccepted  Status = 3 // 骑手接了，在送
	StatusDelivered Status = 4 // 送达
	StatusFailed    Status = 5 // 到总时限没人接
)

func (s Status) String() string {
	switch s {
	case StatusPending:
		return "pending"
	case StatusOffered:
		return "offered"
	case StatusAccepted:
		return "accepted"
	case StatusDelivered:
		return "delivered"
	case StatusFailed:
		return "failed"
	default:
		return fmt.Sprintf("status(%d)", int8(s))
	}
}

// 一轮派单的结果，数值和 dispatch_attempts.outcome 一致。
const (
	outcomeOpen     = 0
	outcomeAccepted = 1
	outcomeRejected = 2
	outcomeTimeout  = 3
)

// riderActive 是 riders.status 里“可以接单”的取值。
const riderActive = 1

// ReasonNoRider 是派单失败的原因码：到总时限没有骑手接。
const ReasonNoRider = "NO_RIDER"

// Dispatch 是 dispatches 表的一行。DestLat、DestLng 是用户的收货地址，不要写进日志。
type Dispatch struct {
	OrderID  int64
	UserID   int64
	StoreID  int64
	CityID   int32
	StoreLat float64
	StoreLng float64
	DestLat  float64
	DestLng  float64
	Status   Status
	// Attempt 是第几轮派单，从 1 开始，改派时加一。
	Attempt int32
	// RiderID 在 OFFERED、ACCEPTED、DELIVERED 时是派给的骑手，其余为 0。
	RiderID int64
	// OfferExpireAt 只在 OFFERED 时有值。
	OfferExpireAt time.Time
	NextMatchAt   time.Time
	MatchTries    int32
	DeadlineAt    time.Time
	FailReason    string
	PaidAt        time.Time
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// ErrStoreNotFound 表示订单的门店不在 stores 表里。重试也不会有，消费者应当把消息送进死信。
var ErrStoreNotFound = errors.New("dispatch: store not found")

// ErrNotFound 表示没有这笔订单的派单。
var ErrNotFound = errors.New("dispatch: not found")

// Store 是派单的 SQL 访问层。
type Store struct {
	db    *sql.DB
	topic string
}

// NewStore 创建访问层。topic 是 DispatchEvent 发往的 topic（带环境前缀）。
func NewStore(db *sql.DB, topic string) *Store { return &Store{db: db, topic: topic} }

// New 是建一条派单要的东西：paid 事件里带来的，加上派单的总时限。
type New struct {
	OrderID int64
	UserID  int64
	StoreID int64
	DestLat float64
	DestLng float64
	PaidAt  time.Time
	// Deadline 是到这时还没人接就失败。
	Deadline time.Time
}

// Create 为一笔已支付的配送订单建一条派单（PENDING，马上可以匹配）。门店的位置和城市从 stores 表取。
//
// 以订单号幂等：已经有了时 created 为 false，什么都不改。paid 事件按至少一次投递，重复的在这里被挡住。
// 门店不存在时返回 ErrStoreNotFound。
func (s *Store) Create(ctx context.Context, n New, now time.Time) (created bool, err error) {
	var (
		city     int32
		lat, lng float64
	)
	err = s.db.QueryRowContext(ctx, "SELECT city_id, lat, lng FROM stores WHERE id = ?", n.StoreID).Scan(&city, &lat, &lng)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("%w: store %d of order %d", ErrStoreNotFound, n.StoreID, n.OrderID)
	}
	if err != nil {
		return false, fmt.Errorf("load store %d: %w", n.StoreID, err)
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO dispatches
		(order_id, user_id, store_id, city_id, store_lat, store_lng, dest_lat, dest_lng,
		 status, attempt, next_match_at, deadline_at, paid_at, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, ?)`,
		n.OrderID, n.UserID, n.StoreID, city, lat, lng, n.DestLat, n.DestLng,
		StatusPending, now, n.Deadline, n.PaidAt, now, now)
	if mysqlx.IsDuplicateKey(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("insert dispatch of order %d: %w", n.OrderID, err)
	}
	return true, nil
}

// OfferResult 是一次占用的结果。
type OfferResult int

const (
	// Offered 表示占上了，派单进入 OFFERED。
	Offered OfferResult = iota + 1
	// RiderBusy 表示这个骑手已经被别的单占了（或者不存在、被停用）。换下一个候选。
	RiderBusy
	// Stale 表示这一单已经不是调用方看到的样子了（别人推进了它）。这一次匹配到此为止。
	Stale
)

// Offer 把骑手占上并把派单标成派给他（PENDING → OFFERED），一个事务。
//
// attempt 是调用方读到的轮次。两个匹配器同时为两笔订单看中同一个骑手时，各自先锁住自己的派单行，
// 再去改骑手的行：先到的那个把 current_order_id 从 NULL 改成自己的订单号并提交，后到的那个等行锁、
// 之后条件不成立、影响 0 行，于是回滚（连同它对派单行的修改）。这和库存扣减的 WHERE available >= n 是同一件事。
func (s *Store) Offer(ctx context.Context, orderID int64, attempt int32, riderID int64, expireAt, now time.Time) (OfferResult, error) {
	res := Offered
	err := mysqlx.InTx(ctx, s.db, func(tx *sql.Tx) error {
		n, err := exec(ctx, tx, `UPDATE dispatches
			SET status = ?, rider_id = ?, offer_expire_at = ?, updated_at = ?
			WHERE order_id = ? AND status = ? AND attempt = ?`,
			StatusOffered, riderID, expireAt, now, orderID, StatusPending, attempt)
		if err != nil {
			return fmt.Errorf("offer dispatch: %w", err)
		}
		if n == 0 {
			res = Stale
			return errRollback
		}
		n, err = exec(ctx, tx, `UPDATE riders SET current_order_id = ?
			WHERE id = ? AND current_order_id IS NULL AND status = ?`, orderID, riderID, riderActive)
		if err != nil {
			return fmt.Errorf("occupy rider: %w", err)
		}
		if n == 0 {
			res = RiderBusy
			return errRollback
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO dispatch_attempts (order_id, attempt, rider_id, outcome, offered_at)
			VALUES (?, ?, ?, ?, ?)`, orderID, attempt, riderID, outcomeOpen, now); err != nil {
			return fmt.Errorf("insert attempt: %w", err)
		}
		return nil
	})
	if err != nil && !errors.Is(err, errRollback) {
		return 0, fmt.Errorf("offer order %d to rider %d: %w", orderID, riderID, err)
	}
	return res, nil
}

// errRollback 让 mysqlx.InTx 回滚而不算错误：前置条件不成立，这个事务里已经做的修改不能留下。
var errRollback = errors.New("dispatch: precondition failed, rolled back")

// ErrNotOffered 表示这一单现在不是“这一轮派给了这个骑手、等他答复”的状态：派给了别人、已经超时改派、
// 或者根本没有这一单。骑手端应当丢掉手里的这一单。
var ErrNotOffered = errors.New("dispatch: not offered to this rider in this attempt")

// Accept 是骑手接单（OFFERED → ACCEPTED）。同一个骑手对同一轮重复调用返回成功。
//
// 接单和超时改派互斥：两条更新都带 status = OFFERED AND attempt = ?，先提交的那个改掉了状态或者轮次，
// 另一个影响 0 行。带轮次是必须的：没有它，骑手超时被改派、之后又轮回到他时，他上一轮迟到的“接单”
// 会被当成这一轮的。
//
// 不看 offer_expire_at：过了截止时间、超时任务还没来得及改派时，骑手仍然可以接。裁决的是状态，不是两边的时钟。
//
// changed 为 true 表示这一次调用真的做了转换（重复的调用为 false）；d 是转换之前读到的行。
func (s *Store) Accept(ctx context.Context, orderID, riderID int64, attempt int32, now time.Time) (changed bool, d *Dispatch, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		var err error
		d, err = lock(ctx, tx, orderID)
		if errors.Is(err, ErrNotFound) {
			return ErrNotOffered
		}
		if err != nil {
			return err
		}
		if d.RiderID != riderID || d.Attempt != attempt {
			return ErrNotOffered
		}
		switch d.Status {
		case StatusAccepted, StatusDelivered:
			return nil // 重复的接单
		case StatusOffered:
		default:
			return ErrNotOffered
		}
		if err := mustExec(ctx, tx, `UPDATE dispatches SET status = ?, offer_expire_at = NULL, updated_at = ?
			WHERE order_id = ? AND status = ? AND attempt = ? AND rider_id = ?`,
			StatusAccepted, now, orderID, StatusOffered, attempt, riderID); err != nil {
			return err
		}
		if err := mustExec(ctx, tx, `UPDATE dispatch_attempts SET outcome = ?, closed_at = ?
			WHERE order_id = ? AND attempt = ? AND outcome = ?`, outcomeAccepted, now, orderID, attempt, outcomeOpen); err != nil {
			return err
		}
		changed = true
		return s.emit(ctx, tx, d, now, &eventv1.DispatchEvent_Accepted{Accepted: &eventv1.DispatchAccepted{RiderId: riderID}})
	})
	if err != nil {
		return false, nil, err
	}
	return changed, d, nil
}

// Reject 是骑手拒绝（OFFERED → PENDING，轮次加一，释放骑手）。同一个骑手对同一轮重复调用返回成功。
// released 为 true 表示这一次调用真的把骑手放了出来（调用方据此改 Redis 里的提示）；d 是转换之前读到的行。
func (s *Store) Reject(ctx context.Context, orderID, riderID int64, attempt int32, now time.Time) (released bool, d *Dispatch, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		var err error
		d, err = lock(ctx, tx, orderID)
		if errors.Is(err, ErrNotFound) {
			return ErrNotOffered
		}
		if err != nil {
			return err
		}
		if d.Status != StatusOffered || d.RiderID != riderID || d.Attempt != attempt {
			// 这一轮已经结束了。是他自己拒的（重复的请求）就算成功，否则是超时了或者从来不是他的。
			if rejected, err := attemptIs(ctx, tx, orderID, attempt, riderID, outcomeRejected); err != nil {
				return err
			} else if rejected {
				return nil
			}
			return ErrNotOffered
		}
		released = true
		return requeue(ctx, tx, d, outcomeRejected, now)
	})
	if err != nil {
		return false, nil, err
	}
	return released, d, nil
}

// Expire 是超时改派（OFFERED → PENDING，轮次加一，释放骑手）：骑手在截止时间之前没有答复。
// attempt 是调用方读到的轮次。riderID 不为 0 表示这一次调用真的把他放了出来；为 0 表示这一轮已经结束
// （他刚好接了、拒了，或者别的实例先改派了），什么都没做。
func (s *Store) Expire(ctx context.Context, orderID int64, attempt int32, now time.Time) (riderID int64, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		d, err := lock(ctx, tx, orderID)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		// 截止时间在锁里再看一遍：调用方是在锁外读到“过期了”的。
		if d.Status != StatusOffered || d.Attempt != attempt || d.OfferExpireAt.After(now) {
			return nil
		}
		riderID = d.RiderID
		return requeue(ctx, tx, d, outcomeTimeout, now)
	})
	if err != nil {
		riderID = 0
	}
	return riderID, err
}

// requeue 把一条 OFFERED 的派单放回 PENDING：轮次加一、马上可以再匹配，并释放骑手。d 是事务里加了锁读到的行。
func requeue(ctx context.Context, tx *sql.Tx, d *Dispatch, outcome int, now time.Time) error {
	if err := mustExec(ctx, tx, `UPDATE dispatches
		SET status = ?, rider_id = NULL, offer_expire_at = NULL, attempt = attempt + 1, match_tries = 0, next_match_at = ?, updated_at = ?
		WHERE order_id = ? AND status = ? AND attempt = ?`,
		StatusPending, now, now, d.OrderID, StatusOffered, d.Attempt); err != nil {
		return err
	}
	if err := release(ctx, tx, d.RiderID, d.OrderID); err != nil {
		return err
	}
	return mustExec(ctx, tx, `UPDATE dispatch_attempts SET outcome = ?, closed_at = ?
		WHERE order_id = ? AND attempt = ? AND outcome = ?`, outcome, now, d.OrderID, d.Attempt, outcomeOpen)
}

// release 释放骑手。只释放“正被这一单占着”的：条件里带着订单号，放不掉别的单的占用。
// 占用和派单的状态是在同一个事务里一起改的，所以这里必定影响一行；不是的话说明不变量已经坏了，回滚并报错。
func release(ctx context.Context, tx *sql.Tx, riderID, orderID int64) error {
	return mustExec(ctx, tx, "UPDATE riders SET current_order_id = NULL WHERE id = ? AND current_order_id = ?", riderID, orderID)
}

// Complete 是骑手送达（ACCEPTED → DELIVERED，释放骑手）。同一个骑手重复调用返回成功。
// released 为 true 表示这一次调用真的把骑手放了出来；d 是转换之前读到的行。
func (s *Store) Complete(ctx context.Context, orderID, riderID int64, now time.Time) (released bool, d *Dispatch, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		var err error
		d, err = lock(ctx, tx, orderID)
		if errors.Is(err, ErrNotFound) {
			return ErrNotOffered
		}
		if err != nil {
			return err
		}
		if d.RiderID != riderID {
			return ErrNotOffered
		}
		switch d.Status {
		case StatusDelivered:
			return nil // 重复的送达
		case StatusAccepted:
		default:
			// 还没接单（OFFERED）就报送达：不合顺序，拒绝。
			return ErrNotOffered
		}
		if err := mustExec(ctx, tx, `UPDATE dispatches SET status = ?, updated_at = ?
			WHERE order_id = ? AND status = ? AND rider_id = ?`, StatusDelivered, now, orderID, StatusAccepted, riderID); err != nil {
			return err
		}
		if err := release(ctx, tx, riderID, orderID); err != nil {
			return err
		}
		released = true
		return s.emit(ctx, tx, d, now, &eventv1.DispatchEvent_Delivered{Delivered: &eventv1.DispatchDelivered{RiderId: riderID}})
	})
	if err != nil {
		return false, nil, err
	}
	return released, d, nil
}

// Fail 把到了总时限还没人接的派单置为失败（PENDING → FAILED），并发出 failed 事件。
// 只对 PENDING 的生效：正派给某个骑手等他答复（OFFERED）的不动，等他接了，或者超时改派回 PENDING 之后再失败。
// failed 为 false 表示这一单已经不是调用方看到的样子，什么都没做。
func (s *Store) Fail(ctx context.Context, orderID int64, attempt int32, reason string, now time.Time) (failed bool, err error) {
	err = s.inTx(ctx, func(tx *sql.Tx) error {
		d, err := lock(ctx, tx, orderID)
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		if d.Status != StatusPending || d.Attempt != attempt || d.DeadlineAt.After(now) {
			return nil
		}
		if err := mustExec(ctx, tx, `UPDATE dispatches SET status = ?, fail_reason = ?, updated_at = ?
			WHERE order_id = ? AND status = ? AND attempt = ?`, StatusFailed, reason, now, orderID, StatusPending, attempt); err != nil {
			return err
		}
		failed = true
		return s.emit(ctx, tx, d, now, &eventv1.DispatchEvent_Failed{Failed: &eventv1.DispatchFailed{Reason: reason}})
	})
	if err != nil {
		failed = false
	}
	return failed, err
}

// Defer 把一条这一次没找到骑手的派单往后推：nextAt 之前不再匹配，match_tries 加一。
// 只对还停在调用方看到的那一轮的 PENDING 生效。
func (s *Store) Defer(ctx context.Context, orderID int64, attempt int32, nextAt, now time.Time) error {
	_, err := s.db.ExecContext(ctx, `UPDATE dispatches SET next_match_at = ?, match_tries = match_tries + 1, updated_at = ?
		WHERE order_id = ? AND status = ? AND attempt = ?`, nextAt, now, orderID, StatusPending, attempt)
	if err != nil {
		return fmt.Errorf("defer dispatch of order %d: %w", orderID, err)
	}
	return nil
}

// emit 在事务里写一条 DispatchEvent 到 outbox。d 是转换之前读到的行（轮次取它的）。
func (s *Store) emit(ctx context.Context, tx *sql.Tx, d *Dispatch, now time.Time, body any) error {
	ev := &eventv1.DispatchEvent{OrderId: d.OrderID, UserId: d.UserID, OccurTime: timestamppb.New(now), Attempt: d.Attempt}
	switch b := body.(type) {
	case *eventv1.DispatchEvent_Accepted:
		ev.Body = b
	case *eventv1.DispatchEvent_Delivered:
		ev.Body = b
	case *eventv1.DispatchEvent_Failed:
		ev.Body = b
	default:
		return fmt.Errorf("dispatch: unknown event body %T", body)
	}
	key, value, err := eventx.MarshalDispatchEvent(ev)
	if err != nil {
		return err
	}
	return outbox.Add(ctx, tx, outbox.Message{Topic: s.topic, Key: key, Payload: value})
}

func (s *Store) inTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	return mysqlx.InTx(ctx, s.db, fn)
}

func exec(ctx context.Context, tx *sql.Tx, query string, args ...any) (int64, error) {
	r, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return r.RowsAffected()
}

// mustExec 执行一条必须恰好影响一行的更新。调用方已经在锁里核对过前置条件，影响 0 行说明有不经过行锁的写入，
// 或者占用和派单的状态对不上了：回滚并报错，不带着坏掉的不变量往下走。
func mustExec(ctx context.Context, tx *sql.Tx, query string, args ...any) error {
	n, err := exec(ctx, tx, query, args...)
	if err != nil {
		return err
	}
	if n != 1 {
		return fmt.Errorf("dispatch: statement affected %d rows under the row lock, want 1: %.60s", n, query)
	}
	return nil
}

const dispatchColumns = `order_id, user_id, store_id, city_id, store_lat, store_lng, dest_lat, dest_lng,
	status, attempt, rider_id, offer_expire_at, next_match_at, match_tries, deadline_at, fail_reason, paid_at, created_at, updated_at`

type scanner interface{ Scan(dest ...any) error }

func scan(row scanner) (*Dispatch, error) {
	var (
		d      Dispatch
		rider  sql.Null[int64]
		expire sql.Null[time.Time]
		reason sql.Null[string]
	)
	err := row.Scan(&d.OrderID, &d.UserID, &d.StoreID, &d.CityID, &d.StoreLat, &d.StoreLng, &d.DestLat, &d.DestLng,
		&d.Status, &d.Attempt, &rider, &expire, &d.NextMatchAt, &d.MatchTries, &d.DeadlineAt, &reason, &d.PaidAt, &d.CreatedAt, &d.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("scan dispatch: %w", err)
	}
	d.RiderID, d.OfferExpireAt, d.FailReason = rider.V, expire.V, reason.V
	return &d, nil
}

// lock 在事务里读派单并加行锁。同一笔派单上的转换都先经过它，所以是一个一个来的。
func lock(ctx context.Context, tx *sql.Tx, orderID int64) (*Dispatch, error) {
	return scan(tx.QueryRowContext(ctx, "SELECT "+dispatchColumns+" FROM dispatches WHERE order_id = ? FOR UPDATE", orderID))
}

func attemptIs(ctx context.Context, tx *sql.Tx, orderID int64, attempt int32, riderID int64, outcome int) (bool, error) {
	var n int
	err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM dispatch_attempts
		WHERE order_id = ? AND attempt = ? AND rider_id = ? AND outcome = ?`, orderID, attempt, riderID, outcome).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("read attempt: %w", err)
	}
	return n > 0, nil
}

// Get 读一笔订单的派单。没有时返回 ErrNotFound。
func (s *Store) Get(ctx context.Context, orderID int64) (*Dispatch, error) {
	return scan(s.db.QueryRowContext(ctx, "SELECT "+dispatchColumns+" FROM dispatches WHERE order_id = ?", orderID))
}

// GetMany 一条查询读一批订单的派单，和 Get 读的是同一个库。重复的订单号只查一次，没有派单的不在结果里，顺序不保证。
// 一批多大由调用方限制。
func (s *Store) GetMany(ctx context.Context, orderIDs []int64) ([]*Dispatch, error) {
	if len(orderIDs) == 0 {
		return nil, nil
	}
	ids := slices.Compact(slices.Sorted(slices.Values(orderIDs)))
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	return s.list(ctx, "SELECT "+dispatchColumns+" FROM dispatches WHERE order_id IN (?"+strings.Repeat(", ?", len(ids)-1)+")", args...)
}

// OfRider 读骑手正在进行的派单（OFFERED 或 ACCEPTED）。他空闲时返回 ErrNotFound。
func (s *Store) OfRider(ctx context.Context, riderID int64) (*Dispatch, error) {
	return scan(s.db.QueryRowContext(ctx, `SELECT `+prefixed("d", dispatchColumns)+`
		FROM riders r JOIN dispatches d ON d.order_id = r.current_order_id WHERE r.id = ?`, riderID))
}

// DuePending 返回该匹配了的 PENDING 派单（next_match_at 不晚于 now），最早的在前，最多 limit 条。
func (s *Store) DuePending(ctx context.Context, now time.Time, limit int) ([]*Dispatch, error) {
	return s.list(ctx, "SELECT "+dispatchColumns+" FROM dispatches WHERE status = ? AND next_match_at <= ? ORDER BY next_match_at LIMIT ?",
		StatusPending, now, limit)
}

// ExpiredOffers 返回过了接单截止时间的 OFFERED 派单，最早的在前，最多 limit 条。
func (s *Store) ExpiredOffers(ctx context.Context, now time.Time, limit int) ([]*Dispatch, error) {
	return s.list(ctx, "SELECT "+dispatchColumns+" FROM dispatches WHERE status = ? AND offer_expire_at <= ? ORDER BY offer_expire_at LIMIT ?",
		StatusOffered, now, limit)
}

// UnderwayInBox 返回一个城市里派给了骑手、还没送达的派单（OFFERED、ACCEPTED），门店或者收货点落在矩形里的（含边），
// 最多 limit 条，顺序不保证。给运维地图用（ADR-0085）。box 不能跨 180 度经线。
func (s *Store) UnderwayInBox(ctx context.Context, cityID int32, box geo.Box, limit int) ([]*Dispatch, error) {
	query, args := underwayInBoxQuery(cityID, box, limit)
	return s.list(ctx, query, args...)
}

// underwayInBoxQuery 返回 UnderwayInBox 的 SQL 和参数。单独拿出来是为了在测试里 EXPLAIN 同一条语句。
//
// 只有 status 走索引，城市和坐标是逐行比的：扫过的行数是所有城市在途的派单数，它不会超过骑手数（一名骑手最多一单），
// 和表里越积越多的已送达的派单无关。FORCE INDEX 是因为表小、或者在途的占多数时，优化器会改成全表扫描。
func underwayInBoxQuery(cityID int32, box geo.Box, limit int) (string, []any) {
	return "SELECT " + dispatchColumns + ` FROM dispatches FORCE INDEX (idx_dispatches_offer)
		WHERE status IN (?, ?) AND city_id = ?
		  AND ((store_lat BETWEEN ? AND ? AND store_lng BETWEEN ? AND ?) OR (dest_lat BETWEEN ? AND ? AND dest_lng BETWEEN ? AND ?))
		LIMIT ?`, []any{
		StatusOffered, StatusAccepted, cityID,
		box.MinLat, box.MaxLat, box.MinLng, box.MaxLng,
		box.MinLat, box.MaxLat, box.MinLng, box.MaxLng, limit,
	}
}

func (s *Store) list(ctx context.Context, query string, args ...any) ([]*Dispatch, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list dispatches: %w", err)
	}
	defer rows.Close()
	var out []*Dispatch
	for rows.Next() {
		d, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list dispatches: %w", err)
	}
	return out, nil
}

// TriedRiders 返回这一单问过的骑手（每一轮派给过的，包括正在等答复的）。改派时不再找他们。
func (s *Store) TriedRiders(ctx context.Context, orderID int64) (map[int64]bool, error) {
	ids, err := s.int64s(ctx, "SELECT DISTINCT rider_id FROM dispatch_attempts WHERE order_id = ?", orderID)
	if err != nil {
		return nil, fmt.Errorf("list tried riders of order %d: %w", orderID, err)
	}
	out := make(map[int64]bool, len(ids))
	for _, id := range ids {
		out[id] = true
	}
	return out, nil
}

// BusyRiders 返回一个城市里被占着的骑手。对账用：Redis 里的提示以它为准。
func (s *Store) BusyRiders(ctx context.Context, cityID int32) ([]int64, error) {
	ids, err := s.int64s(ctx, "SELECT id FROM riders WHERE city_id = ? AND current_order_id IS NOT NULL", cityID)
	if err != nil {
		return nil, fmt.Errorf("list busy riders of city %d: %w", cityID, err)
	}
	return ids, nil
}

func (s *Store) int64s(ctx context.Context, query string, args ...any) ([]int64, error) {
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// InFlight 是在途的派单数，给指标用。
type InFlight struct {
	Pending, Offered, Accepted int64
}

// CountInFlight 数在途的派单。走 status 开头的索引。
func (s *Store) CountInFlight(ctx context.Context) (InFlight, error) {
	var c InFlight
	err := s.db.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM dispatches WHERE status = ?),
		(SELECT COUNT(*) FROM dispatches WHERE status = ?),
		(SELECT COUNT(*) FROM dispatches WHERE status = ?)`,
		StatusPending, StatusOffered, StatusAccepted).Scan(&c.Pending, &c.Offered, &c.Accepted)
	if err != nil {
		return InFlight{}, fmt.Errorf("count in-flight dispatches: %w", err)
	}
	return c, nil
}

// Violations 检查占用和派单两边对不对得上（设计文档 10b 的 5.8），返回每一处不一致的描述；一致时为空。
// 测试在每个并发用例结束时调用它，对账也可以用。在有写入的同时调用可能看到进行到一半的事务之外的假象吗？
// 不会：占用和派单的状态是在同一个事务里改的，一次一致性读看到的要么都是改之前的、要么都是改之后的；
// 三条查询放在一个可重复读的事务里，用的是同一个快照。
func (s *Store) Violations(ctx context.Context) ([]string, error) {
	var out []string
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	checks := []struct{ what, query string }{
		// 骑手被占着，但他指向的派单不是“进行中、而且是派给他的”。
		{"rider %d is occupied by order %d, which is not in progress with him", fmt.Sprintf(`SELECT r.id, r.current_order_id FROM riders r
			LEFT JOIN dispatches d ON d.order_id = r.current_order_id AND d.rider_id = r.id AND d.status IN (%d, %d)
			WHERE r.current_order_id IS NOT NULL AND d.order_id IS NULL`, StatusOffered, StatusAccepted)},
		// 派单进行中，但它的骑手没有被它占着。
		{"order %d is in progress with rider %d, who is not occupied by it", fmt.Sprintf(`SELECT d.order_id, d.rider_id FROM dispatches d
			LEFT JOIN riders r ON r.id = d.rider_id AND r.current_order_id = d.order_id
			WHERE d.status IN (%d, %d) AND r.id IS NULL`, StatusOffered, StatusAccepted)},
		// 不在进行中的派单却记着骑手（DELIVERED 除外，它留着送达的人）。
		{"order %d is not in progress but still names rider %d", fmt.Sprintf(`SELECT order_id, rider_id FROM dispatches
			WHERE status IN (%d, %d) AND rider_id IS NOT NULL`, StatusPending, StatusFailed)},
	}
	for _, c := range checks {
		pairs, err := idPairs(ctx, tx, c.query)
		if err != nil {
			return nil, fmt.Errorf("check invariants: %w", err)
		}
		for _, p := range pairs {
			out = append(out, fmt.Sprintf(c.what, p[0], p[1]))
		}
	}
	return out, nil
}

func idPairs(ctx context.Context, tx *sql.Tx, query string) ([][2]int64, error) {
	rows, err := tx.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][2]int64
	for rows.Next() {
		var p [2]int64
		if err := rows.Scan(&p[0], &p[1]); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// prefixed 给逗号分隔的列名各加上表的别名。
func prefixed(alias, columns string) string {
	out := make([]byte, 0, len(columns)+64)
	start := true
	for i := range len(columns) {
		c := columns[i]
		if start && c != ' ' && c != '\n' && c != '\t' {
			out = append(out, alias...)
			out = append(out, '.')
			start = false
		}
		if c == ',' {
			start = true
		}
		out = append(out, c)
	}
	return string(out)
}
