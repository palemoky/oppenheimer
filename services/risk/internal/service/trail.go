package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/palemoky/oppenheimer/api/eventx"
	riskv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/risk/v1"
	"github.com/palemoky/oppenheimer/pkg/kafkax"
)

const (
	// DefaultTrailQueue 是通过的决策等着发的队列长度。按每条约 500 字节算是几兆内存。
	DefaultTrailQueue = 8192
	// DefaultTrailBatch 是一次发多少条。
	DefaultTrailBatch = 200
	// DefaultTrailLinger 是队列里不够一批时最多等多久再发。
	DefaultTrailLinger = 20 * time.Millisecond
	// DefaultBlockedSendTimeout 是被拦的决策同步发的时限。
	DefaultBlockedSendTimeout = 50 * time.Millisecond
	// maxBlockedInFlight 是在途的被拦决策的发送个数的上限。
	maxBlockedInFlight = 512
	// trailSendTimeout 是后台发一批的时限，也是被拦的决策那一次发送本身的时限（等它的时限是 BlockedSendTimeout）。
	trailSendTimeout = 5 * time.Second
)

// TrailConfig 是留痕的配置。
type TrailConfig struct {
	Sender kafkax.Sender
	// Topic 是带环境前缀的 topic 名。
	Topic  string
	Logger *slog.Logger
	// 下面几个不填用默认值。
	Queue              int
	Batch              int
	Linger             time.Duration
	BlockedSendTimeout time.Duration
}

// Trail 把决策的留痕发到 Kafka（设计文档 9a 第 7 节）。两条路：
//
//   - 通过的决策：放进一个有界的队列，后台攒成批发。队列满了就丢、记指标。通过的是绝大多数，
//     丢几条不影响什么；让它们等 Kafka 的确认，等于把 Kafka 的延迟加到每一次决策上。
//   - 被拦的决策（需验证、拒绝）：当场发、等确认，最多等 BlockedSendTimeout。没等到就把整条记录打进日志（发送留在后台继续），
//     结果不变。被拦的人会来问“为什么拦我”，这些不能丢；被拦的请求多等几毫秒没有人在乎。
//
// 它是一个 app.Component：Start 跑后台的发送，Stop 把队列里剩下的发完。
type Trail struct {
	cfg   TrailConfig
	queue chan *riskv1.DecisionRecord
	stop  chan struct{}
	// blocked 限制在途的同步发送的个数，见 sendBlocked。
	blocked chan struct{}
	once    sync.Once
	done    chan struct{}
}

// NewTrail 创建 Trail。
func NewTrail(cfg TrailConfig) (*Trail, error) {
	if cfg.Sender == nil || cfg.Topic == "" || cfg.Logger == nil {
		return nil, errors.New("service: trail needs a sender, a topic and a logger")
	}
	if cfg.Queue <= 0 {
		cfg.Queue = DefaultTrailQueue
	}
	if cfg.Batch <= 0 {
		cfg.Batch = DefaultTrailBatch
	}
	if cfg.Linger <= 0 {
		cfg.Linger = DefaultTrailLinger
	}
	if cfg.BlockedSendTimeout <= 0 {
		cfg.BlockedSendTimeout = DefaultBlockedSendTimeout
	}
	return &Trail{
		cfg:     cfg,
		queue:   make(chan *riskv1.DecisionRecord, cfg.Queue),
		stop:    make(chan struct{}),
		blocked: make(chan struct{}, maxBlockedInFlight),
		done:    make(chan struct{}),
	}, nil
}

// Name 实现 app.Component。
func (t *Trail) Name() string { return "risk-trail" }

// Record 实现 Recorder。它不返回错误：留痕出什么事都不改变决策的结果。
func (t *Trail) Record(ctx context.Context, rec *riskv1.DecisionRecord, blocked bool) {
	if !blocked {
		select {
		case t.queue <- rec:
		default:
			trailRecords.Add(ctx, 1, trailDroppedFull)
		}
		return
	}
	if err := t.sendBlocked(ctx, rec); err != nil {
		// 等不到确认的那一种先不计数：发送还在后台，结果出来时由 sendBlocked 里的协程记成 sent_late 或 logged。
		// 日志现在就打：进程在结果出来之前退出的话，这一行是唯一的一份。
		if !errors.Is(err, errBlockedSendSlow) {
			trailRecords.Add(ctx, 1, trailLogged)
		}
		t.cfg.Logger.WarnContext(ctx, "blocked decision not confirmed by the trail topic in time, logging it instead",
			"error", err, "record", protojson.Format(rec))
		return
	}
	trailRecords.Add(ctx, 1, trailSent)
}

// errBlockedSendSlow 是被拦的决策等了 BlockedSendTimeout 还没有得到 Kafka 的确认。
var errBlockedSendSlow = errors.New("service: trail send not confirmed in time")

// errBlockedSendBusy 是在途的同步发送已经到了上限（Kafka 多半不可用），这一条不再发。
var errBlockedSendBusy = errors.New("service: too many trail sends in flight")

// sendBlocked 发一条被拦的决策，最多等 BlockedSendTimeout。返回错误时调用方把记录打进日志。
//
// 等的时限和发的时限是两个：发在另一个协程里，用 trailSendTimeout；这里只等 BlockedSendTimeout，到了就走，
// 那一次发送留在后台继续（之后可能成功：日志里一条、库里也一条，按决策号是同一条）。
// 不能把 BlockedSendTimeout 直接放在发送的 ctx 上（2026-12-21 CI 上查到的，franz-go 的 Produce 文档）：
//
//   - 一条已经进了缓冲的记录，它的 ctx 取消时，客户端把**同一个分区里所有还在缓冲的记录**一起判失败。
//     Kafka 慢了 50 毫秒，一条被拦的决策就会带走同分区里一批通过的决策。
//   - 取消只看一批里第一条记录的 ctx。被拦的这一条排在别的记录后面时，它的 ctx 到了也不会返回，
//     要等前面那条的时限（5 秒）：Kafka 不可用时每个被拦的决策都卡 5 秒，超过 gateway 给风控的 100 毫秒，
//     风控就被当成不可用。
//
// 在途的发送有上限（blocked 信号量）：Kafka 不可用时每条被拦的决策都会留下一个等 5 秒的协程，
// 攻击流量下被拦的可以很多。满了就不发，直接进日志。
//
// 等的人走了之后，这一条的去向由发送的协程记：之后发成功是 sent_late（日志里一条、库里也一条），
// 发失败才是 logged（只在日志里）。原来等不到就记 logged，2026-12-23 压测里两条被拦的决策各等过了 50 毫秒，
// 告警 RiskBlockedTrailLost 说“库里没有这些决策”，而两条都在库里。谁来记用一次 CAS 定：
// 协程先到，结果交给等的人；等的人先到，协程自己记。
func (t *Trail) sendBlocked(ctx context.Context, rec *riskv1.DecisionRecord) error {
	kr, err := t.record(rec)
	if err != nil {
		return err
	}
	select {
	case t.blocked <- struct{}{}:
	default:
		return errBlockedSendBusy
	}
	// 不跟着请求的 ctx 取消：调用方超时放手了，这条留痕也要发出去。链路信息还留着。
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), trailSendTimeout)
	done := make(chan error, 1)
	// settled 由先到的一方置位：发送的协程（结果交给等的人）或者等的人（时限到了，放手）。
	var settled atomic.Bool
	go func() {
		defer func() { <-t.blocked }()
		defer cancel()
		_, err := t.cfg.Sender.Send(sctx, kr)
		if settled.CompareAndSwap(false, true) {
			done <- err
			return
		}
		// 等的人已经走了，记录在那时打进了日志。
		if err != nil {
			trailRecords.Add(sctx, 1, trailLogged)
			t.cfg.Logger.ErrorContext(sctx, "blocked decision's trail send failed after the wait was given up, the log is its only copy",
				"error", err, "decision_id", rec.GetDecisionId())
			return
		}
		trailRecords.Add(sctx, 1, trailSentLate)
	}()
	timer := time.NewTimer(t.cfg.BlockedSendTimeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		if !settled.CompareAndSwap(false, true) {
			// 协程刚好先到：结果已经在 done 里（有缓冲，不会等）。
			return <-done
		}
		return errBlockedSendSlow
	}
}

func (t *Trail) record(rec *riskv1.DecisionRecord) (kafkax.Record, error) {
	key, value, err := eventx.MarshalRiskDecision(rec)
	if err != nil {
		return kafkax.Record{}, err
	}
	return kafkax.Record{Topic: t.cfg.Topic, Key: key, Value: value}, nil
}

// Start 实现 app.Component：攒批、发送，直到 Stop。
func (t *Trail) Start(ctx context.Context) error {
	defer close(t.done)
	batch := make([]kafkax.Record, 0, t.cfg.Batch)
	timer := time.NewTimer(t.cfg.Linger)
	defer timer.Stop()
	for {
		select {
		case rec := <-t.queue:
			batch = t.appendRecord(ctx, batch, rec)
			if len(batch) >= t.cfg.Batch {
				batch = t.flush(ctx, batch)
			}
		case <-timer.C:
			batch = t.flush(ctx, batch)
			timer.Reset(t.cfg.Linger)
		case <-t.stop:
			// 把已经在队列里的发完再走。Stop 之后 gRPC 已经停了，不会再有新的进来。
			for {
				select {
				case rec := <-t.queue:
					batch = t.appendRecord(ctx, batch, rec)
					if len(batch) >= t.cfg.Batch {
						batch = t.flush(ctx, batch)
					}
					continue
				default:
				}
				break
			}
			t.flush(ctx, batch)
			return nil
		}
	}
}

func (t *Trail) appendRecord(ctx context.Context, batch []kafkax.Record, rec *riskv1.DecisionRecord) []kafkax.Record {
	kr, err := t.record(rec)
	if err != nil {
		trailRecords.Add(ctx, 1, trailSendError)
		t.cfg.Logger.ErrorContext(ctx, "encode decision record failed", "error", err, "decision_id", rec.GetDecisionId())
		return batch
	}
	return append(batch, kr)
}

// flush 发一批，返回清空了的切片。发不出去的就丢了：这条路上只有通过的决策。
func (t *Trail) flush(ctx context.Context, batch []kafkax.Record) []kafkax.Record {
	if len(batch) == 0 {
		return batch
	}
	sctx, cancel := context.WithTimeout(ctx, trailSendTimeout)
	errs, err := t.cfg.Sender.Send(sctx, batch...)
	cancel()
	failed := 0
	for _, e := range errs {
		if e != nil {
			failed++
		}
	}
	if err != nil && failed == 0 {
		failed = len(batch)
	}
	if failed > 0 {
		trailRecords.Add(ctx, int64(failed), trailSendError)
		t.cfg.Logger.WarnContext(ctx, "decision records not sent", "failed", failed, "batch", len(batch), "error", err)
	}
	if sent := len(batch) - failed; sent > 0 {
		trailRecords.Add(ctx, int64(sent), trailSent)
	}
	return batch[:0]
}

// Stop 实现 app.Component。
func (t *Trail) Stop(ctx context.Context) error {
	t.once.Do(func() { close(t.stop) })
	select {
	case <-t.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("service: trail did not drain in time: %w", ctx.Err())
	}
}

// TrailStore 把留痕写进 risk_db.decision。它是 risk.decisions 的消费者的 handler。
type TrailStore struct {
	DB *sql.DB
}

// decisionInsertTimeout 是写一批的时限。
const decisionInsertTimeout = 5 * time.Second

// HandleDecisions 是按批的 handler：一批一条多行的 INSERT IGNORE。主键是决策号，重复投递的写不进第二次。
//
// 解不开的消息：整批里有一条就让整批失败，消费者会退回逐条处理；只有一条的批里它被标成永久错误、进死信，
// 不挡住分区（ADR-0021）。
func (s TrailStore) HandleDecisions(ctx context.Context, msgs []kafkax.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	var sb strings.Builder
	sb.WriteString(`INSERT IGNORE INTO decision
		(decision_id, user_id, scene, decision, reason, rule_set_version, degraded, decide_time, record) VALUES `)
	args := make([]any, 0, len(msgs)*9)
	for i, m := range msgs {
		rec, err := eventx.UnmarshalRiskDecision(m.Value)
		if err == nil && (rec.GetDecisionId() <= 0 || rec.GetRequest().GetUserId() <= 0 || rec.GetDecideTime() == nil) {
			err = errors.New("decision record without decision_id, user_id or decide_time")
		}
		if err != nil {
			err = fmt.Errorf("service: decision record at %s[%d]@%d: %w", m.Topic, m.Partition, m.Offset, err)
			if len(msgs) == 1 {
				return kafkax.Permanent(err)
			}
			return err
		}
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString("(?,?,?,?,?,?,?,?,?)")
		args = append(args, rec.GetDecisionId(), rec.GetRequest().GetUserId(), int32(rec.GetRequest().GetScene()),
			int32(rec.GetDecision()), rec.GetReason(), rec.GetRuleSetVersion(), rec.GetDegraded(),
			rec.GetDecideTime().AsTime().UTC(), m.Value)
	}
	ctx, cancel := context.WithTimeout(ctx, decisionInsertTimeout)
	defer cancel()
	res, err := s.DB.ExecContext(ctx, sb.String(), args...)
	if err != nil {
		return fmt.Errorf("service: insert %d decision records: %w", len(msgs), err)
	}
	if n, err := res.RowsAffected(); err == nil {
		trailStored.Add(ctx, n)
	}
	return nil
}
