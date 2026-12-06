package judge

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadTruthOfControl(t *testing.T) {
	dir := t.TempDir()
	dirs := TruthDirs{Scenarios: filepath.Join(dir, "scenarios"), Controls: filepath.Join(dir, "controls")}
	if err := os.MkdirAll(filepath.Join(dirs.Controls, "c001"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dirs.Controls, "c001", "truth.md"), []byte(truthMD), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := LoadTruth(dirs, "c001"); err != nil || len(got.Evidence) != 3 {
		t.Errorf("LoadTruth(c001) = %+v, %v", got, err)
	}
	// 对照场景的答案不在故障场景的目录里找，反过来也一样。
	if _, err := LoadTruth(TruthDirs{Scenarios: dirs.Controls, Controls: dirs.Scenarios}, "c001"); err == nil {
		t.Error("a control's truth must be read from the controls directory")
	}
	for _, id := range []string{"c01", "x001", "c001/..", ""} {
		if _, err := LoadTruth(dirs, id); err == nil {
			t.Errorf("LoadTruth(%q) must reject the id", id)
		}
	}
}

func TestIDs(t *testing.T) {
	for id, want := range map[string][2]bool{
		"s001":       {true, false},
		"c001":       {true, true},
		"c1":         {false, false},
		"s001.old-1": {false, false},
	} {
		if ValidID(id) != want[0] || IsControl(id) != want[1] {
			t.Errorf("%s: ValidID %v IsControl %v, want %v", id, ValidID(id), IsControl(id), want)
		}
	}
}
