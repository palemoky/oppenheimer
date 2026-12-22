package handrolled_test

import (
	"context"
	"database/sql"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/experiments/remediation"
	"github.com/palemoky/oppenheimer/experiments/remediation/conformance"
	"github.com/palemoky/oppenheimer/experiments/remediation/fakeexec"
	"github.com/palemoky/oppenheimer/experiments/remediation/handrolled"
	"github.com/palemoky/oppenheimer/pkg/testdb"
)

type harness struct {
	db   *sql.DB
	exec *fakeexec.Fake
	cfg  handrolled.Config
	svc  *handrolled.Engine

	cancel context.CancelFunc
	done   chan struct{}
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	db := testdb.New(t, handrolled.Migrations, handrolled.MigrationsDir)
	p := conformance.Policy()
	h := &harness{
		db:   db,
		exec: fakeexec.New(),
		cfg: handrolled.Config{
			Policy:       p,
			Lease:        p.StepTimeout + 500*time.Millisecond,
			PollInterval: 50 * time.Millisecond,
			Concurrency:  4,
			Logger:       slog.New(slog.DiscardHandler),
		},
	}
	svc, err := handrolled.New(db, h.exec, h.cfg)
	if err != nil {
		t.Fatalf("handrolled.New: %v", err)
	}
	h.svc = svc
	t.Cleanup(func() { h.StopWorker(t) })
	return h
}

func (h *harness) Service() remediation.Service { return h.svc }
func (h *harness) Exec() *fakeexec.Fake         { return h.exec }

// StartWorker 每次都新建一个 Engine：处理进程除了数据库之外没有别的状态可以带过来。
func (h *harness) StartWorker(t *testing.T) {
	t.Helper()
	eng, err := handrolled.New(h.db, h.exec, h.cfg)
	if err != nil {
		t.Fatalf("handrolled.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel, h.done = cancel, make(chan struct{})
	go func() {
		defer close(h.done)
		_ = eng.Run(ctx)
	}()
}

func (h *harness) StopWorker(*testing.T) {
	if h.cancel == nil {
		return
	}
	h.cancel()
	<-h.done
	h.cancel = nil
}

func TestConformance(t *testing.T) {
	conformance.Run(t, func(t *testing.T) conformance.Harness { return newHarness(t) })
}

// 流水和状态在同一个事务里写，所以一张走完的单的流水是完整的一条链。
func TestEventsRecordEveryTransition(t *testing.T) {
	h := newHarness(t)
	h.StartWorker(t)
	p := remediation.Proposal{ID: "ev-1", RunID: "run-1", Kind: remediation.KindScale, Target: "prod/order", TTL: time.Minute}
	if _, err := h.svc.Propose(t.Context(), p); err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if _, err := h.svc.Decide(t.Context(), p.ID, remediation.Decision{Approve: true, By: "alice"}); err != nil {
		t.Fatalf("Decide: %v", err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		rec, err := h.svc.Get(t.Context(), p.ID)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if rec.Status == remediation.StatusSucceeded {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("status = %s, want %s", rec.Status, remediation.StatusSucceeded)
		}
		time.Sleep(20 * time.Millisecond)
	}
	events, err := h.svc.Events(t.Context(), p.ID)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	want := []string{
		"proposed (proposed by run run-1)",
		"proposed -> approved (decided by alice)",
		"approved -> applying",
		"applying -> verifying",
		"verifying -> succeeded",
	}
	if strings.Join(events, "\n") != strings.Join(want, "\n") {
		t.Errorf("events:\n%s\nwant:\n%s", strings.Join(events, "\n"), strings.Join(want, "\n"))
	}
}

func TestNewRejectsLeaseNotLongerThanStepTimeout(t *testing.T) {
	cfg := handrolled.DefaultConfig()
	cfg.Lease = cfg.Policy.StepTimeout
	if _, err := handrolled.New(nil, fakeexec.New(), cfg); err == nil {
		t.Fatal("New accepted a lease equal to the step timeout")
	}
}
