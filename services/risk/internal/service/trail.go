package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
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
	// trailSendTimeout 是后台发一批的时限。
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
//   - 被拦的决策（需验证、拒绝）：当场发、等确认，最多等 BlockedSendTimeout。发不出去就把整条记录打进日志，
//     结果不变。被拦的人会来问“为什么拦我”，这些不能丢；被拦的请求多等几毫秒没有人在乎。
//
// 它是一个 app.Component：Start 跑后台的发送，Stop 把队列里剩下的发完。
type Trail struct {
	cfg   TrailConfig
	queue chan *riskv1.DecisionRecord
	stop  chan struct{}
	once  sync.Once
	done  chan struct{}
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
		cfg:   cfg,
		queue: make(chan *riskv1.DecisionRecord, cfg.Queue),
		stop:  make(chan struct{}),
		done:  make(chan struct{}),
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
	kr, err := t.record(rec)
	if err == nil {
		// 不跟着请求的 ctx 取消：调用方超时放手了，这条留痕也要发出去。链路信息还留着。
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), t.cfg.BlockedSendTimeout)
		_, err = t.cfg.Sender.Send(sctx, kr)
		cancel()
	}
	if err == nil {
		trailRecords.Add(ctx, 1, trailSent)
		return
	}
	trailRecords.Add(ctx, 1, trailLogged)
	t.cfg.Logger.WarnContext(ctx, "blocked decision not sent to the trail topic, logging it instead",
		"error", err, "record", protojson.Format(rec))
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
