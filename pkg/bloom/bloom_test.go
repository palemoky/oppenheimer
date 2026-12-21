package bloom_test

import (
	"encoding/binary"
	"errors"
	"math"
	"math/rand/v2"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/palemoky/oppenheimer/pkg/bloom"
)

// keys 生成 n 个互不相同的键：前缀字节区分“加进去的”和“没加过的”两组，保证两组不相交；
// 后面 8 字节来自固定种子的随机数，模拟没有规律的用户号、设备号。
func keys(prefix byte, n int, seed uint64) [][]byte {
	r := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	out := make([][]byte, n)
	for i := range n {
		k := make([]byte, 17)
		k[0] = prefix
		binary.BigEndian.PutUint64(k[1:], r.Uint64())
		// 再拼上序号，保证同一组内也不重复。
		binary.BigEndian.PutUint64(k[9:], uint64(i))
		out[i] = k
	}
	return out
}

// measureFPR 返回 probes 中测出 true 的比例。probes 都不在过滤器里，所以这就是误判率。
func measureFPR(f *bloom.Filter, probes [][]byte) float64 {
	var fp int
	for _, k := range probes {
		if f.Test(k) {
			fp++
		}
	}
	return float64(fp) / float64(len(probes))
}

// theoreticalFPR 是放进 n 个键后的理论误判率 (1 - e^(-kn/m))^k。
func theoreticalFPR(m uint64, k int, n uint64) float64 {
	return math.Pow(1-math.Exp(-float64(k)*float64(n)/float64(m)), float64(k))
}

func TestNoFalseNegatives(t *testing.T) {
	t.Parallel()
	for _, n := range []int{1, 10, 1_000, 100_000} {
		t.Run(strconv.Itoa(n), func(t *testing.T) {
			t.Parallel()
			f, err := bloom.New(uint64(n), 0.01)
			if err != nil {
				t.Fatal(err)
			}
			ks := keys('a', n, uint64(n))
			for _, k := range ks {
				f.Add(k)
			}
			for _, k := range ks {
				if !f.Test(k) || !f.TestString(string(k)) {
					t.Fatalf("false negative for %x", k)
				}
			}
			if got := f.Added(); got != uint64(n) {
				t.Fatalf("Added = %d, want %d", got, n)
			}
		})
	}
}

func TestAddStringMatchesAdd(t *testing.T) {
	t.Parallel()
	f, err := bloom.New(1000, 0.01)
	if err != nil {
		t.Fatal(err)
	}
	f.AddString("user:42")
	if !f.Test([]byte("user:42")) {
		t.Fatal("key added with AddString not found by Test")
	}
	f.Add([]byte("device:7"))
	if !f.TestString("device:7") {
		t.Fatal("key added with Add not found by TestString")
	}
}

// TestFalsePositiveRate 测实际误判率。哈希种子是每个过滤器随机的（见包文档），所以结果不能逐位复现；
// 但 1M 次探测在 p=0.1% 时标准差约 3%，下面的上下界离期望有十几个标准差，不会偶然失败。
func TestFalsePositiveRate(t *testing.T) {
	t.Parallel()
	const n = 100_000
	probes := keys('b', 1_000_000, 2)
	in := keys('a', n, 1)
	for _, p := range []float64{0.01, 0.001} {
		t.Run(strconv.FormatFloat(p, 'g', -1, 64), func(t *testing.T) {
			t.Parallel()
			f, err := bloom.New(n, p)
			if err != nil {
				t.Fatal(err)
			}
			for _, k := range in {
				f.Add(k)
			}
			got := measureFPR(f, probes)
			t.Logf("n=%d p=%v: m=%d (%.2f bits/key) k=%d measured=%.5f theoretical=%.5f estimated=%.5f",
				n, p, f.Bits(), float64(f.Bits())/n, f.K(), got, theoreticalFPR(f.Bits(), f.K(), n), f.EstimatedFPR())
			if got > 1.5*p || got < p/3 {
				t.Fatalf("measured FPR %.5f, want within [%.5f, %.5f]", got, p/3, 1.5*p)
			}
			// 刚好放满 n 个时，最优参数下约一半的位是 1。
			if fr := f.FillRatio(); fr < 0.45 || fr > 0.55 {
				t.Fatalf("FillRatio = %.3f at capacity, want about 0.5", fr)
			}
		})
	}
}

func TestOptimalSize(t *testing.T) {
	t.Parallel()
	cases := []struct {
		n           uint64
		p           float64
		bitsPerItem float64
		k           int
	}{
		{1_000_000, 0.01, 9.585, 7},
		{1_000_000, 0.001, 14.378, 10},
		{1_000, 0.5, 1.443, 1},
	}
	for _, c := range cases {
		m, k := bloom.OptimalSize(c.n, c.p)
		if got := m / float64(c.n); math.Abs(got-c.bitsPerItem) > 0.01 {
			t.Errorf("n=%d p=%v: %.3f bits/item, want %.3f", c.n, c.p, got, c.bitsPerItem)
		}
		if k != c.k {
			t.Errorf("n=%d p=%v: k = %d, want %d", c.n, c.p, k, c.k)
		}
		f, err := bloom.New(c.n, c.p)
		if err != nil {
			t.Fatal(err)
		}
		// m 向上取到 64 的倍数，最多多 63 位。
		if f.Bits()%64 != 0 || f.Bits() < uint64(m) || f.Bits()-uint64(m) >= 64 {
			t.Errorf("n=%d p=%v: Bits = %d, want %v rounded up to a multiple of 64", c.n, c.p, f.Bits(), m)
		}
		if f.K() != c.k {
			t.Errorf("n=%d p=%v: K = %d, want %d", c.n, c.p, f.K(), c.k)
		}
	}
}

// TestOverfull 放进 3 倍于定大小时的键：不会漏判，误判率大幅上升，EstimatedFPR 跟得上实际值。
func TestOverfull(t *testing.T) {
	t.Parallel()
	const n, p = 10_000, 0.01
	f, err := bloom.New(n, p)
	if err != nil {
		t.Fatal(err)
	}
	in := keys('a', 3*n, 3)
	probes := keys('b', 200_000, 4)
	var prevEst float64
	for round := range 3 {
		for _, k := range in[round*n : (round+1)*n] {
			f.Add(k)
		}
		est, got := f.EstimatedFPR(), measureFPR(f, probes)
		t.Logf("after %dn: estimated=%.4f measured=%.4f theoretical=%.4f", round+1, est, got, theoreticalFPR(f.Bits(), f.K(), uint64((round+1)*n)))
		if est <= prevEst {
			t.Fatalf("EstimatedFPR did not rise: %.4f -> %.4f", prevEst, est)
		}
		prevEst = est
		if math.Abs(est-got) > 0.25*got+0.002 {
			t.Fatalf("after %dn: EstimatedFPR %.4f does not track measured %.4f", round+1, est, got)
		}
	}
	if prevEst < 20*p {
		t.Fatalf("EstimatedFPR at 3n = %.4f, expected far above target %v", prevEst, p)
	}
	for _, k := range in {
		if !f.Test(k) {
			t.Fatal("false negative in overfull filter")
		}
	}
}

// TestConcurrentAddTest 是后台协程增量加键、请求协程同时在测的场景，要在 -race 下跑。
func TestConcurrentAddTest(t *testing.T) {
	t.Parallel()
	const writers, perWriter, readers = 4, 20_000, 4
	f, err := bloom.New(writers*perWriter, 0.01)
	if err != nil {
		t.Fatal(err)
	}
	groups := make([][][]byte, writers)
	for w := range writers {
		groups[w] = keys(byte('A'+w), perWriter, uint64(w))
	}

	var done atomic.Bool
	var readersWG, writersWG sync.WaitGroup
	for r := range readers {
		readersWG.Go(func() {
			probes := groups[r%writers]
			for i := 0; !done.Load(); i++ {
				f.Test(probes[i%len(probes)])
			}
		})
	}
	for w := range writers {
		writersWG.Go(func() {
			for i, k := range groups[w] {
				f.Add(k)
				// 自己刚加完的键立刻就要能测出来，不用等其他写者。
				if !f.Test(k) {
					t.Errorf("writer %d: key %d not found right after Add", w, i)
					return
				}
			}
		})
	}
	writersWG.Wait()
	done.Store(true)
	readersWG.Wait()

	for w, g := range groups {
		for i, k := range g {
			if !f.Test(k) {
				t.Fatalf("writer %d key %d: false negative after all writers finished", w, i)
			}
		}
	}
	if got := f.Added(); got != writers*perWriter {
		t.Fatalf("Added = %d, want %d", got, writers*perWriter)
	}
}

func TestInvalidArguments(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		n    uint64
		p    float64
	}{
		{"zero n", 0, 0.01},
		{"zero p", 100, 0},
		{"p one", 100, 1},
		{"negative p", 100, -0.1},
		{"p above one", 100, 1.5},
		{"NaN p", 100, math.NaN()},
		{"too large", math.MaxUint64, 1e-9},
	} {
		if _, err := bloom.New(c.n, c.p); !errors.Is(err, bloom.ErrInvalidArgument) {
			t.Errorf("New %s: err = %v, want ErrInvalidArgument", c.name, err)
		}
	}
	for _, c := range []struct {
		name string
		m    uint64
		k    int
	}{
		{"zero bits", 0, 3},
		{"too many bits", bloom.MaxBits + 1, 3},
		{"zero k", 1024, 0},
		{"negative k", 1024, -1},
		{"k too large", 1024, bloom.MaxK + 1},
	} {
		if _, err := bloom.NewWithSize(c.m, c.k); !errors.Is(err, bloom.ErrInvalidArgument) {
			t.Errorf("NewWithSize %s: err = %v, want ErrInvalidArgument", c.name, err)
		}
	}
	f, err := bloom.NewWithSize(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if f.Bits() != 64 {
		t.Fatalf("NewWithSize(1, 1).Bits() = %d, want 64", f.Bits())
	}
}

func TestEmptyFilter(t *testing.T) {
	t.Parallel()
	f, err := bloom.New(1000, 0.01)
	if err != nil {
		t.Fatal(err)
	}
	if f.TestString("anything") {
		t.Fatal("empty filter reported a key as present")
	}
	if f.FillRatio() != 0 || f.EstimatedFPR() != 0 || f.Added() != 0 {
		t.Fatalf("empty filter: fill=%v est=%v added=%d", f.FillRatio(), f.EstimatedFPR(), f.Added())
	}
}

func TestZeroAllocs(t *testing.T) {
	// 不并行：AllocsPerRun 统计的是整个进程的分配，别的用例同时在跑会干扰。
	f, err := bloom.New(1000, 0.01)
	if err != nil {
		t.Fatal(err)
	}
	key := []byte("user:123456")
	s := "device:abcdef"
	for name, fn := range map[string]func(){
		"Add":        func() { f.Add(key) },
		"AddString":  func() { f.AddString(s) },
		"Test":       func() { f.Test(key) },
		"TestString": func() { f.TestString(s) },
	} {
		if a := testing.AllocsPerRun(1000, fn); a != 0 {
			t.Errorf("%s allocates %v times per call, want 0", name, a)
		}
	}
}

// TestMemoryVsMap 回答“为什么不直接用 map”：同样 1M 个键，过滤器和 map[string]struct{} 各占多少内存。
func TestMemoryVsMap(t *testing.T) {
	if testing.Short() {
		t.Skip("allocates a 1M-entry map")
	}
	const n = 1_000_000
	filterBytes, mapBytes := memoryComparison(n)
	t.Logf("1M keys: bloom(p=0.1%%) = %.2f MiB (%.1f bits/key), map[string]struct{} = %.2f MiB (%.0f bytes/key incl. key strings)",
		float64(filterBytes)/(1<<20), float64(filterBytes)*8/n, float64(mapBytes)/(1<<20), float64(mapBytes)/n)
	if mapBytes < 10*filterBytes {
		t.Fatalf("map (%d bytes) is not much larger than filter (%d bytes)", mapBytes, filterBytes)
	}
}

// memoryComparison 返回 n 个键时过滤器（p=0.1%）位数组的字节数，以及 map[string]struct{}
// 连同键字符串一起占的堆内存（GC 前后 HeapAlloc 之差）。键形如 "user:1234567"，接近真实的用户号。
func memoryComparison(n int) (filterBytes, mapBytes uint64) {
	f, err := bloom.New(uint64(n), 0.001)
	if err != nil {
		panic(err)
	}
	filterBytes = f.Bits() / 8

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	m := make(map[string]struct{})
	for i := range n {
		m["user:"+strconv.Itoa(1_000_000+i)] = struct{}{}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(m)
	return filterBytes, after.HeapAlloc - before.HeapAlloc
}
