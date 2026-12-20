package prorate

import (
	"errors"
	"math"
	"math/rand/v2"
	"testing"
)

func TestDue(t *testing.T) {
	tests := []struct {
		name                                   string
		amount, quantity, cumulative, recorded int64
		want                                   int64
	}{
		{"first of three", 100, 3, 1, 0, 33},
		{"second of three", 100, 3, 2, 33, 33},
		{"last of three takes the remainder", 100, 3, 3, 66, 34},
		{"two at once", 100, 3, 2, 0, 66},
		{"all at once", 100, 3, 3, 0, 100},
		{"single unit line", 999, 1, 1, 0, 999},
		{"divides evenly", 90, 3, 2, 30, 30},
		{"nothing to give", 0, 5, 3, 0, 0},
		{"tiny amount, early units get zero", 1, 3, 1, 0, 0},
		{"tiny amount, still zero", 1, 3, 2, 0, 0},
		{"tiny amount, last unit gets it", 1, 3, 3, 0, 1},
		{"zero units so far", 100, 3, 0, 0, 0},
		// 两笔各 1 件的退款记了 33 和 33，第一笔失败后 recorded 是 33、累计回到 1 件；再退 1 件。
		{"after a failed refund", 100, 3, 2, 33, 33},
		// 三笔各 1 件记了 0、0、1，前两笔失败：recorded 是 1，累计 2 件时按件数只该有 0。
		{"recorded ahead of target clamps to zero", 1, 3, 2, 1, 0},
		{"recorded ahead, last unit", 1, 3, 3, 1, 0},
		{"no overflow near the int64 limit", math.MaxInt64, math.MaxInt64, math.MaxInt64 - 1, 0, math.MaxInt64 - 1},
		{"large amount, half", math.MaxInt64 - 1, 2, 1, 0, (math.MaxInt64 - 1) / 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := Due(tt.amount, tt.quantity, tt.cumulative, tt.recorded)
			if err != nil {
				t.Fatalf("Due: %v", err)
			}
			if got != tt.want {
				t.Errorf("Due(%d, %d, %d, %d) = %d, want %d", tt.amount, tt.quantity, tt.cumulative, tt.recorded, got, tt.want)
			}
		})
	}
}

func TestDueRejectsInconsistentArguments(t *testing.T) {
	tests := []struct {
		name                                   string
		amount, quantity, cumulative, recorded int64
	}{
		{"negative amount", -1, 3, 1, 0},
		{"zero quantity", 100, 0, 0, 0},
		{"negative quantity", 100, -3, 0, 0},
		{"negative cumulative", 100, 3, -1, 0},
		{"cumulative beyond quantity", 100, 3, 4, 0},
		{"negative recorded", 100, 3, 1, -1},
		{"recorded beyond amount", 100, 3, 3, 101},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got, err := Due(tt.amount, tt.quantity, tt.cumulative, tt.recorded); !errors.Is(err, ErrInvalid) {
				t.Errorf("Due = %d, %v; want ErrInvalid", got, err)
			}
		})
	}
}

// 一行上随机地退款、让在途的退款失败，任何时刻都核对：每次退的不为负、记下的不超过这一方的钱、
// 件数退完时一分不差。失败的退款把件数和金额一起放回来。
func TestDueInvariantsUnderRandomRefundsAndFailures(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	type refund struct{ units, amount int64 }
	for range 20000 {
		quantity := rng.Int64N(8) + 1
		amount := rng.Int64N(200)
		if rng.IntN(10) == 0 {
			amount = rng.Int64N(math.MaxInt64)
		}
		var live []refund
		left := quantity
		recorded := func() (sum int64) {
			for _, r := range live {
				sum += r.amount
			}
			return sum
		}
		for range 16 {
			switch {
			case len(live) > 0 && rng.IntN(4) == 0:
				i := rng.IntN(len(live))
				left += live[i].units
				live = append(live[:i], live[i+1:]...)
			case left > 0:
				units := rng.Int64N(left) + 1
				got, err := Due(amount, quantity, quantity-left+units, recorded())
				if err != nil {
					t.Fatalf("Due(amount=%d quantity=%d): %v", amount, quantity, err)
				}
				if got < 0 {
					t.Fatalf("negative refund %d (amount=%d quantity=%d live=%v)", got, amount, quantity, live)
				}
				live = append(live, refund{units, got})
				left -= units
			}
			sum := recorded()
			if sum > amount {
				t.Fatalf("refunded %d of %d (quantity=%d live=%v)", sum, amount, quantity, live)
			}
			if left == 0 && sum != amount {
				t.Fatalf("all %d units refunded but total is %d, want %d (live=%v)", quantity, sum, amount, live)
			}
		}
	}
}

// 没有失败的退款时，同样的件数不管分几次、按什么次序退，总和都一样。
func TestDueIsOrderIndependent(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	for range 20000 {
		quantity := rng.Int64N(10) + 1
		amount := rng.Int64N(1000)
		total := rng.Int64N(quantity + 1)
		var done, sum int64
		for done < total {
			units := rng.Int64N(total-done) + 1
			got, err := Due(amount, quantity, done+units, sum)
			if err != nil {
				t.Fatalf("Due: %v", err)
			}
			done += units
			sum += got
		}
		want, err := Due(amount, quantity, total, 0)
		if err != nil {
			t.Fatalf("Due: %v", err)
		}
		if sum != want {
			t.Fatalf("amount=%d quantity=%d: refunding %d units in steps gave %d, in one go %d", amount, quantity, total, sum, want)
		}
	}
}
