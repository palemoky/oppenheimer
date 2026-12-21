package bloom_test

import (
	"strconv"
	"testing"

	"github.com/palemoky/oppenheimer/pkg/bloom"
)

const benchN = 1_000_000

// benchKeys 返回 n 个形如 "user:1234567" 的键，start 不同的两组互不相交。
func benchKeys(start, n int) []string {
	out := make([]string, n)
	for i := range n {
		out[i] = "user:" + strconv.Itoa(start+i)
	}
	return out
}

// filledFilter 返回为 1M 个键、0.1% 定大小并已放满的过滤器，以及放进去的键和一组不在里面的键。
func filledFilter(b *testing.B) (f *bloom.Filter, in, out []string) {
	b.Helper()
	f, err := bloom.New(benchN, 0.001)
	if err != nil {
		b.Fatal(err)
	}
	in, out = benchKeys(10_000_000, benchN), benchKeys(20_000_000, benchN)
	for _, k := range in {
		f.AddString(k)
	}
	return f, in, out
}

func BenchmarkAdd(b *testing.B) {
	f, err := bloom.New(benchN, 0.001)
	if err != nil {
		b.Fatal(err)
	}
	ks := benchKeys(10_000_000, benchN)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		f.AddString(ks[i%benchN])
		i++
	}
}

func BenchmarkTestHit(b *testing.B) {
	f, in, _ := filledFilter(b)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		f.TestString(in[i%benchN])
		i++
	}
	b.ReportMetric(float64(f.Bits()/8), "mem-bytes")
}

func BenchmarkTestMiss(b *testing.B) {
	f, _, out := filledFilter(b)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		f.TestString(out[i%benchN])
		i++
	}
	b.ReportMetric(float64(f.Bits()/8), "mem-bytes")
}

func BenchmarkTestParallel(b *testing.B) {
	f, in, out := filledFilter(b)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			// 一半命中一半不命中。
			if i&1 == 0 {
				f.TestString(in[i%benchN])
			} else {
				f.TestString(out[i%benchN])
			}
			i++
		}
	})
}

// BenchmarkMapLookup 是对照组：用 map[string]struct{} 存全部 1M 个键做精确判断。
// mem-bytes 是 map 连同键字符串的堆内存，和上面过滤器的 mem-bytes 对比。
func BenchmarkMapLookup(b *testing.B) {
	_, mapBytes := memoryComparison(benchN)
	m := make(map[string]struct{}, benchN)
	in, out := benchKeys(10_000_000, benchN), benchKeys(20_000_000, benchN)
	for _, k := range in {
		m[k] = struct{}{}
	}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		if i&1 == 0 {
			_ = m[in[i%benchN]]
		} else {
			_ = m[out[i%benchN]]
		}
		i++
	}
	b.ReportMetric(float64(mapBytes), "mem-bytes")
}
