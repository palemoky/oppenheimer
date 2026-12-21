package expr

import (
	"encoding/json/v2"
	"os"
	"testing"
)

// BenchSet 是 testdata/bench_rules.json：一组有代表性的规则、它们用到的特征和一个请求的特征值。
// 放在 JSON 里而不是 Go 代码里，是为了以后拿别的语言实现同一个求值器时，跑的是同一组规则。
type BenchSet struct {
	Schema []struct {
		Name string `json:"name"`
		Type string `json:"type"`
	} `json:"schema"`
	Values []struct {
		Name   string  `json:"name"`
		Int    *int64  `json:"int"`
		String *string `json:"string"`
		Bool   *bool   `json:"bool"`
	} `json:"values"`
	Rules []struct {
		Name string `json:"name"`
		Src  string `json:"src"`
		Want bool   `json:"want"`
	} `json:"rules"`
}

type benchRule struct {
	name string
	prog *Program
	want bool
}

func loadBenchSet(tb testing.TB) (*BenchSet, *Values, []benchRule) {
	tb.Helper()
	data, err := os.ReadFile("testdata/bench_rules.json")
	if err != nil {
		tb.Fatal(err)
	}
	var set BenchSet
	if err := json.Unmarshal(data, &set); err != nil {
		tb.Fatal(err)
	}
	types := map[string]Type{"int": TypeInt, "string": TypeString, "bool": TypeBool}
	var fields []Field
	for _, f := range set.Schema {
		fields = append(fields, Field{Name: f.Name, Type: types[f.Type]})
	}
	s, err := NewSchema(fields)
	if err != nil {
		tb.Fatal(err)
	}
	v := NewValues(s)
	for _, x := range set.Values {
		slot, _, ok := s.Lookup(x.Name)
		if !ok {
			tb.Fatalf("value for unknown feature %q", x.Name)
		}
		switch {
		case x.Int != nil:
			v.SetInt(slot, *x.Int)
		case x.String != nil:
			v.SetString(slot, *x.String)
		case x.Bool != nil:
			v.SetBool(slot, *x.Bool)
		}
	}
	var rules []benchRule
	for _, r := range set.Rules {
		p, err := Compile(r.Src, s)
		if err != nil {
			tb.Fatalf("%s: %v", r.Name, err)
		}
		rules = append(rules, benchRule{r.Name, p, r.Want})
	}
	return &set, v, rules
}

func TestBenchSet(t *testing.T) {
	_, v, rules := loadBenchSet(t)
	for _, r := range rules {
		got, err := r.prog.Eval(v)
		if err != nil || got != r.want {
			t.Errorf("%s: Eval = %v, %v; want %v", r.name, got, err, r.want)
		}
		if n := testing.AllocsPerRun(100, func() { _, _ = r.prog.Eval(v) }); n != 0 {
			t.Errorf("%s: %v allocs per Eval, want 0", r.name, n)
		}
	}
}

func BenchmarkEval(b *testing.B) {
	_, v, rules := loadBenchSet(b)
	for _, r := range rules {
		b.Run(r.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = r.prog.Eval(v)
			}
		})
	}
	// 整组规则过一遍，接近一次决策里表达式部分的开销。
	b.Run("all", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			for _, r := range rules {
				_, _ = r.prog.Eval(v)
			}
		}
	})
}

func BenchmarkCompile(b *testing.B) {
	set, _, rules := loadBenchSet(b)
	s := rules[0].prog.schema
	b.ReportAllocs()
	for b.Loop() {
		for _, r := range set.Rules {
			if _, err := Compile(r.Src, s); err != nil {
				b.Fatal(err)
			}
		}
	}
}
