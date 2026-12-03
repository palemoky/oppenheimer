package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEvalDispatch(t *testing.T) {
	for _, tc := range []struct {
		args []string
		code int
		out  string
	}{
		{[]string{"eval"}, 2, "commands:"},
		{[]string{"eval", "help"}, 0, "diagnose"},
		{[]string{"eval", "nope"}, 2, `unknown eval command "nope"`},
		{[]string{"eval", "question"}, 2, "-prometheus-url and -since"},
		{[]string{"eval", "diagnose"}, 2, "-variants, -question-file and -out are required"},
	} {
		var stdout, stderr bytes.Buffer
		if code := run(tc.args, &stdout, &stderr); code != tc.code || !strings.Contains(stdout.String()+stderr.String(), tc.out) {
			t.Errorf("run(%v) = %d, output %q; want %d and %q", tc.args, code, stdout.String()+stderr.String(), tc.code, tc.out)
		}
	}
}

func TestKubeConfigImpersonate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "kubeconfig")
	const kc = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster: {server: "https://127.0.0.1:6443"}
users:
- name: u
  user: {token: "t"}
contexts:
- name: x
  context: {cluster: c, user: u}
current-context: x
`
	if err := os.WriteFile(path, []byte(kc), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := kubeConfig(serveConfig{kubeconfig: path, impersonate: "system:serviceaccount:monitoring:agent"})
	if err != nil {
		t.Fatal(err)
	}
	if c.Impersonate.UserName != "system:serviceaccount:monitoring:agent" {
		t.Errorf("impersonate = %q", c.Impersonate.UserName)
	}
	c, err = kubeConfig(serveConfig{kubeconfig: path})
	if err != nil || c.Impersonate.UserName != "" {
		t.Errorf("without -impersonate: %+v, %v", c.Impersonate, err)
	}
	if _, err := kubeConfig(serveConfig{impersonate: "x"}); err == nil {
		t.Error("-impersonate without a way to reach the apiserver was accepted")
	}
}
