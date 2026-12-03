package capture

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"

	cdcv1 "github.com/palemoky/oppenheimer/api/gen/oppenheimer/cdc/v1"
	"github.com/palemoky/oppenheimer/pkg/retry"
)

// 读位点撞到 Kafka 的可重试错误（topic 刚建好，leader 还没传开）要重试到成功，
// 别的错误不重试，ctx 到期就停。
func TestCheckpointLoadRetriesRetriableKafkaErrors(t *testing.T) {
	t.Parallel()
	fast := loadRetry
	fast.Initial, fast.Max = time.Millisecond, 2*time.Millisecond

	calls := 0
	want := &cdcv1.Checkpoint{GtidSet: "u:1-5"}
	cp, err := retryLoad(t.Context(), fast, func(context.Context) (*cdcv1.Checkpoint, error) {
		calls++
		if calls <= 3 {
			// 和 loadOnce 一样包一层，确认包过的错误也认得出来。
			return nil, fmt.Errorf("end offset of t: %w", kerr.NotLeaderForPartition)
		}
		return want, nil
	})
	if err != nil || cp != want || calls != 4 {
		t.Fatalf("retryLoad = %v, %v after %d calls; want the checkpoint after 4", cp, err, calls)
	}

	calls = 0
	permanent := errors.New("unmarshal checkpoint")
	if _, err := retryLoad(t.Context(), fast, func(context.Context) (*cdcv1.Checkpoint, error) {
		calls++
		return nil, permanent
	}); !errors.Is(err, permanent) || calls != 1 {
		t.Fatalf("a non-retriable error: err %v after %d calls, want it returned after 1", err, calls)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = retryLoad(ctx, retry.Policy{MaxAttempts: 1 << 20, Initial: time.Millisecond, Max: time.Millisecond, Retryable: kerr.IsRetriable},
		func(context.Context) (*cdcv1.Checkpoint, error) { return nil, kerr.NotLeaderForPartition })
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, kerr.NotLeaderForPartition) {
		t.Fatalf("after the deadline: %v, want both the deadline and the last Kafka error", err)
	}
}
