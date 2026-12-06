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
	// 没有对照场景、没有 residual.json 时不出那两节。
	for _, absent := range []string{"Controls", "residual", "control scenarios"} {
		if strings.Contains(out, absent) {
			t.Errorf("output has %q:\n%s", absent, out)
		}
	}
}

func TestControlsReportedSeparately(t *testing.T) {
	passDir, scenariosDir := pass(t, map[string]map[string]string{
		"s001": {"A-1": judge.Hit, "A-2": judge.Hit, "B-1": judge.Miss, "B-2": judge.Miss},
		"c001": {"A-1": judge.Hit, "A-2": judge.Miss, "B-1": judge.Hit, "B-2": ""},
	})
	// 对照场景没有 scenario.yaml。
	if err := os.RemoveAll(filepath.Join(scenariosDir, "c001")); err != nil {
		t.Fatal(err)
	}
	rows, warnings, err := Load(passDir, scenariosDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 8 || len(warnings) != 0 {
		t.Fatalf("rows = %d (want 8), warnings = %v", len(rows), warnings)
	}
	var b bytes.Buffer
	if err := Write(&b, rows, warnings); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	for _, want := range []string{
		// 对照场景不改变故障场景的口径。
		"1 scenarios, 4 runs, 2 variants (plus 1 control scenarios, 4 runs, reported separately)",
		"| A | 2 | 2/2 (100%) |",
		"| B | 2 | 0/2 (0%) |",
		"| A vs B | 1 | 0 | 0 | 1.000 (no difference shown) | +2 | 1.000 (no difference shown) |",
		"## Controls (no fault injected)",
		"| variant | runs | hit | partial | miss | no_answer |",
		"| A | 2 | 1/2 (50%) | 0 | 1 | 0 |",
		"| B | 2 | 1/2 (50%) | 0 | 0 | 1 |",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output lacks %q:\n%s", want, out)
		}
	}
	// 按档、按类别的表里没有对照场景的空档。
	if strings.Contains(out, "|  |") {
		t.Errorf("a control leaked into a table:\n%s", out)
	}
}

func TestResidualTable(t *testing.T) {
	scen := map[string]map[string]string{}
	for _, id := range []string{"s001", "s002", "s003", "s004", "s005"} {
		scen[id] = map[string]string{"A-1": judge.Hit, "A-2": judge.Hit, "B-1": judge.Miss, "B-2": judge.Miss}
	}
	passDir, scenariosDir := pass(t, scen)
	write(t, filepath.Join(passDir, "s001", "residual.json"), `{"checked_at":"2026-12-03T00:00:00Z","waited_seconds":0,"clean":true,"alerts":[]}`)
	write(t, filepath.Join(passDir, "s002", "residual.json"), `{"checked_at":"2026-12-03T00:00:00Z","waited_seconds":120,"clean":false,"alerts":[{"name":"X","state":"firing","burn":"slow"},{"name":"Y","state":"pending","burn":"slow"}]}`)
	write(t, filepath.Join(passDir, "s003", "residual.json"), `{"checked_at":"2026-12-03T00:00:00Z","waited_seconds":300,"clean":false,"alerts":[{"name":"X","state":"firing","burn":"slow"},{"name":"Z","state":"firing"}]}`)
	write(t, filepath.Join(passDir, "s004", "residual.json"), `{"checked_at":"2026-12-03T00:00:00Z","waited_seconds":300,"clean":false,"alerts":[{"name":"F","state":"firing","burn":"fast"}]}`)
	rows, warnings, err := Load(passDir, scenariosDir)
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := Write(&b, rows, warnings); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	for _, want := range []string{
		"## Hit rate by residual alerts at injection",
		"| none | 2/2 (100%) | 0/2 (0%) |",
		"| slow burn only | 2/2 (100%) | 0/2 (0%) |",
		"| other | 4/4 (100%) | 0/4 (0%) |",
		"| unknown | 2/2 (100%) | 0/2 (0%) |",
		// 5 个场景的差值都是 +2：精确枚举 32 种，|和| ≥ 10 的只有全正全负，p = 2/32，和 5 比 0 的符号检验一样。
		"| A vs B | 5 | 0 | 0 | 0.062 (no difference shown) | +10 | 0.062 (no difference shown) |",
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
