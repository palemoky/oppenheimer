package fake

import (
	"math"
	"slices"
	"testing"
)

func TestEmbedder(t *testing.T) {
	e := New(64, "")
	if e.Model() != "fake@64" || e.Dim() != 64 {
		t.Errorf("%s %d", e.Model(), e.Dim())
	}
	vecs, err := e.Embed(t.Context(), []string{"连接数顶满 1203", "连接数顶满 1203", "支付成功", "", "。"})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(vecs[0], vecs[1]) {
		t.Error("not deterministic")
	}
	for i, v := range vecs {
		var n float64
		for _, x := range v {
			n += float64(x) * float64(x)
		}
		if math.Abs(n-1) > 1e-5 {
			t.Errorf("vector %d: |v|^2 = %v", i, n)
		}
	}
	if slices.Equal(vecs[0], vecs[2]) {
		t.Error("different texts got the same vector")
	}
}
