package evalstat

import (
	"math"
	"testing"
)

func near(a, b float64) bool { return math.Abs(a-b) < 5e-4 }

func TestWilson(t *testing.T) {
	// 参照值是按公式手算的：p̂=0.5、n=60 时中心 0.5，半宽 1.96*sqrt(0.25/60+3.8415/14400)/(1+3.8415/60)。
	cases := []struct {
		k, n   int
		lo, hi float64
	}{
		{30, 60, 0.3773, 0.6227},
		{20, 20, 0.8389, 1},
		{0, 20, 0, 0.1611},
		{1, 3, 0.0615, 0.7923},
	}
	for _, c := range cases {
		lo, hi := Wilson(c.k, c.n)
		if !near(lo, c.lo) || !near(hi, c.hi) {
			t.Errorf("Wilson(%d, %d) = (%.4f, %.4f), want (%.4f, %.4f)", c.k, c.n, lo, hi, c.lo, c.hi)
		}
	}
	if lo, hi := Wilson(0, 0); lo != 0 || hi != 1 {
		t.Errorf("Wilson(0, 0) = (%v, %v), want (0, 1)", lo, hi)
	}
}

func TestSignTest(t *testing.T) {
	cases := []struct {
		wins, losses int
		p            float64
	}{
		{0, 0, 1},
		{5, 0, 0.0625},   // 2 * (1/32)
		{6, 0, 0.03125},  // 2 * (1/64)
		{0, 6, 0.03125},  // 对称
		{8, 2, 0.109375}, // 2 * (1+10+45)/1024
		{5, 5, 1},
	}
	for _, c := range cases {
		if got := SignTest(c.wins, c.losses); math.Abs(got-c.p) > 1e-12 {
			t.Errorf("SignTest(%d, %d) = %v, want %v", c.wins, c.losses, got, c.p)
		}
	}
}
