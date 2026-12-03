package main

import (
	"strings"
	"testing"
)

// 入库的目录是写死的白名单：在连库之前就拒绝，chaos/ 下的东西进不了检索库。
func TestIngestRejectsDirectoriesOutsideTheAllowList(t *testing.T) {
	cases := [][]string{
		{"--kind", "runbook", "--dir", "chaos/scenarios"},
		{"--kind", "runbook", "--dir", "docs/postmortems"},
		{"--kind", "postmortem", "--dir", "docs"},
		{"--kind", "truth"},
	}
	for _, args := range cases {
		err := runIngest(t.Context(), args)
		if err == nil || !strings.Contains(err.Error(), "can only be ingested from") && !strings.Contains(err.Error(), "--kind must be") {
			t.Errorf("%v: err = %v", args, err)
		}
	}
}

func TestFirstLines(t *testing.T) {
	got := firstLines("\n\n  a  \n\nb\nc\n", 2)
	if len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("got %q", got)
	}
	long := firstLines(strings.Repeat("长", 150), 2)
	if len([]rune(long[0])) != 101 {
		t.Errorf("not truncated: %d", len([]rune(long[0])))
	}
}
