package evalreport

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/palemoky/oppenheimer/services/agent/internal/judge"
)

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

const reportJSON = `{"summary":"s","root_cause":"r","confidence":"high","evidence":[],"ruled_out":[],"next_checks":[],"suggested_actions":[]}`

// pass 建一轮：每个场景两个变体各两遍。classes[场景][变体-遍] 是判法；空串表示没交报告，"unjudged" 表示交了没判。
func pass(t *testing.T, classes map[string]map[string]string) (passDir, scenariosDir string) {
	t.Helper()
	dir := t.TempDir()
	passDir, scenariosDir = filepath.Join(dir, "pass"), filepath.Join(dir, "scenarios")
	for id, runs := range classes {
		write(t, filepath.Join(scenariosDir, id, "scenario.yaml"), "id: "+id+"\nrisk: 1\ncategory: network\nblind: yes\n")
		write(t, filepath.Join(passDir, id, "trigger.json"), `{"question":"q","source":"alert","since":"2026-12-03T00:00:00Z","decided_at":"2026-12-03T00:01:00Z"}`)
		var items []string
		for _, name := range []string{"A-1", "A-2", "B-1", "B-2"} {
			class := runs[name]
			outcome := "reported"
			if class == "" {
				outcome = "max_turns"
			}
			items = append(items, fmt.Sprintf(`{"variant":%q,"repeat":%s,"dir":%q,"outcome":%q,"limit_hit":"","turns":10,"tool_calls":12,"cost_usd":0.02,"duration_ms":90000,"fault_active_at_end":true}`,
				name[:1], name[2:], name, outcome))
			run := filepath.Join(passDir, id, name)
			write(t, filepath.Join(run, "summary.json"), `{"id":"`+name+`","trigger":"eval","outcome":"`+outcome+`","turns":10,"tool_calls":{},"usage":{},"cost_usd":0.02,"started_at":"2026-12-03T00:01:00Z","duration_ms":90000}`)
			if class == "" {
				continue
			}
			write(t, filepath.Join(run, "report.json"), reportJSON)
			if class == "unjudged" {
				continue
			}
			f := judge.NewFile(id, judge.Truth{RootCause: "x", Evidence: []string{"e1", "e2"}},
				judge.Result{Verdict: judge.Verdict{Rationale: "r", RootCause: class, EvidenceCovered: []int{1}}, Model: "m"}, 0.001, time.Now())
			if err := judge.WriteFile(filepath.Join(run, "verdict.json"), f); err != nil {
				t.Fatal(err)
			}
		}
		write(t, filepath.Join(passDir, id, "diagnose.json"),
			`{"question":"q","variants_sha256":"x","started_at":"2026-12-03T00:01:00Z","ended_at":"2026-12-03T00:03:00Z","total_cost_usd":0.08,"runs":[`+strings.Join(items, ",")+`]}`)
	}
	return passDir, scenariosDir
}

func TestLoadAndWrite(t *testing.T) {
	passDir, scenariosDir := pass(t, map[string]map[string]string{
		"s001": {"A-1": judge.Hit, "A-2": judge.Hit, "B-1": judge.Miss, "B-2": judge.Partial},
		"s002": {"A-1": judge.Hit, "A-2": "", "B-1": judge.Miss, "B-2": "unjudged"},
	})
	// 没有 diagnose.json 的场景目录和改过名的旧目录。
	write(t, filepath.Join(passDir, "s003", "orchestrate.log"), "x")
	write(t, filepath.Join(passDir, "s001.old-1", "diagnose.json"), "not json")

	rows, warnings, err := Load(passDir, scenariosDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 7 || len(warnings) != 2 {
		t.Fatalf("rows = %d (want 7), warnings = %v (want 2)", len(rows), warnings)
	}
	var b bytes.Buffer
	if err := Write(&b, rows, warnings); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	for _, want := range []string{
		"2 scenarios, 7 runs, 2 variants",
		"| A | 4 | 3/4 (75%) |", // 没交报告的那一遍算 no_answer，在分母里
		"| B | 3 | 0/3 (0%) |",
		"| A vs B | 2 | 0 | 0 | 0.500 (no difference shown) |",
		"s002 B-2: no verdict by judge",
		"s003: no diagnose.json",
		"| (no report) | 0/1 (0%) | – |",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
}

func TestQuantile(t *testing.T) {
	var rows []Row
	for i := range 10 {
		rows = append(rows, Row{Turns: i + 1})
	}
	turns := func(r Row) int { return r.Turns }
	if p50, p90 := quantile(rows, 0.5, turns), quantile(rows, 0.9, turns); p50 != 5 || p90 != 9 {
		t.Errorf("p50 = %d, p90 = %d; want 5 and 9", p50, p90)
	}
	if quantile(nil, 0.5, turns) != 0 {
		t.Error("empty set should give 0")
	}
}
