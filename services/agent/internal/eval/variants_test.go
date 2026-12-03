package eval

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/palemoky/oppenheimer/services/agent/internal/llm"
	"github.com/palemoky/oppenheimer/services/agent/internal/loop"
)

func TestParseManifestRejects(t *testing.T) {
	for _, tc := range []struct{ body, want string }{
		{`{"variants":[{"name":"A","provider":"anthropic","repeats":1,"temperature":1}]}`, "temperature"},
		{`{"variants":[{"name":"A","provider":"anthropic","repeats":1}],"extra":1}`, "extra"},
		{`{"variants":[]}`, "empty"},
		{`{"variants":[{"name":"A-1","provider":"anthropic","repeats":1}]}`, "must match"},
		{`{"variants":[{"name":"","provider":"anthropic","repeats":1}]}`, "must match"},
		{`{"variants":[{"name":"A","repeats":1},{"name":"A","repeats":1}]}`, "duplicate"},
		{`{"variants":[{"name":"A","provider":"anthropic"}]}`, "repeats"},
		{`{"variants":[{"name":"A","provider":"anthropic","repeats":1,"max_turns":-1}]}`, "max_turns"},
	} {
		_, err := ParseManifest([]byte(tc.body))
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("ParseManifest(%s) = %v, want an error about %q", tc.body, err, tc.want)
		}
	}
}

func fakeClient(llm.Options) (llm.Client, error) { return &scriptedModel{conc: &concurrency{}}, nil }

func TestPrepare(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "terse.md"), []byte("be terse"), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := ParseManifest([]byte(`{"variants":[
{"name":"A","provider":"deepseek","repeats":1},
{"name":"B","provider":"anthropic","model":"claude-haiku-5-5","system_file":"terse.md","max_turns":7,"repeats":2}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cs, err := Prepare(m, PrepareConfig{
		Dir: dir, DefaultSystem: "default", NewClient: fakeClient,
		Getenv: func(k string) string { return map[string]string{"DEEPSEEK_API_KEY": "d", "ANTHROPIC_API_KEY": "a"}[k] },
	})
	if err != nil {
		t.Fatal(err)
	}
	if cs[0].Model != "deepseek-flash" || cs[0].Runner.System != "default" || cs[0].Runner.Limits.MaxTurns != loop.DefaultLimits().MaxTurns || cs[0].Price.Peak == nil {
		t.Errorf("A = %+v", cs[0])
	}
	if cs[1].Runner.System != "be terse" || cs[1].SystemSHA256 != digest([]byte("be terse")) || cs[1].Runner.Limits.MaxTurns != 7 {
		t.Errorf("B = %+v", cs[1])
	}
}

func TestPrepareFailsAtStartup(t *testing.T) {
	keys := func(string) string { return "k" }
	for _, tc := range []struct {
		body   string
		getenv func(string) string
		want   string
	}{
		{`{"variants":[{"name":"A","provider":"deepseek","repeats":1}]}`, func(string) string { return "" }, "DEEPSEEK_API_KEY"},
		{`{"variants":[{"name":"A","provider":"anthropic","model":"claude-unknown","repeats":1}]}`, keys, "no price"},
		{`{"variants":[{"name":"A","provider":"nope","repeats":1}]}`, keys, "unknown provider"},
		{`{"variants":[{"name":"A","provider":"anthropic","system_file":"missing.md","repeats":1}]}`, keys, "system prompt"},
	} {
		m, err := ParseManifest([]byte(tc.body))
		if err != nil {
			t.Fatal(err)
		}
		_, err = Prepare(m, PrepareConfig{Dir: t.TempDir(), DefaultSystem: "s", Getenv: tc.getenv, NewClient: fakeClient})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Prepare(%s) = %v, want an error about %q", tc.body, err, tc.want)
		}
	}
}
