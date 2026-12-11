package kube_test

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"k8s.io/client-go/rest"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/scrothers/kubemcp/internal/cluster"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
)

func TestExplainPluginErrors(t *testing.T) {
	t.Parallel()
	b := &kube.Backend{Name: "eks", PluginOutput: func(time.Time, int) []string { return []string{"Token has expired"} }}
	for msg, want := range map[string][]string{
		`Get "https://x/api": getting credentials: exec: executable aws failed with exit code 255`: {
			`the credential plugin aws failed for context "eks"`, "aws sso login", "aws said:\n    Token has expired",
		},
		`getting credentials: exec: executable /opt/bin/mystery failed with exit code 1`: {`the credential plugin mystery failed`, "mystery said:"},
		"getting credentials: exec: executable kubelogin not found\n\nIt looks like you are trying to use a client-go credential plugin": {
			"kubelogin is not on kubemcp's PATH", "set PATH",
		},
		"getting credentials: exec plugin cannot support interactive mode: standard input is not a terminal": {
			"needs a terminal", "kubectl --context eks get ns",
		},
	} {
		got := b.Explain(errors.New(msg)).Error()
		for _, w := range want {
			if !strings.Contains(got, w) {
				t.Errorf("Explain(%q) = %q, want %q", msg, got, w)
			}
		}
	}
	// No output source: no quote.
	bare := &kube.Backend{Name: "eks"}
	if got := bare.Explain(errors.New("exec: executable aws failed with exit code 1")).Error(); strings.Contains(got, "said:") {
		t.Errorf("quoted nothing: %q", got)
	}
}

// TestExplainRealPlugin runs a failing credential plugin through
// client-go. It captures os.Stderr, so it can't run in parallel.
func TestExplainRealPlugin(t *testing.T) { //nolint:paralleltest // mutates os.Stderr
	dir := t.TempDir()
	plugin := filepath.Join(dir, "aws")
	script := "#!/bin/sh\necho 'Error loading SSO Token: Token for my-sso does not exist' >&2\nexit 255\n"
	if err := os.WriteFile(plugin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	tail := cluster.NewStderrTail()
	restore, err := tail.Capture()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(restore)

	for name, command := range map[string]string{"failing": plugin, "missing": filepath.Join(dir, "kubelogin")} {
		c, err := cluster.New(name, &rest.Config{Host: "https://127.0.0.1:1", ExecProvider: &clientcmdapi.ExecConfig{
			APIVersion: "client.authentication.k8s.io/v1", Command: command, InteractiveMode: clientcmdapi.NeverExecInteractiveMode,
		}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.Discovery.ServerVersion()
		if err == nil {
			t.Fatalf("%s: no error", name)
		}
		got := (&kube.Backend{Name: name, PluginOutput: tail.Since}).Explain(err).Error()
		want := map[string]string{"failing": "aws said:\n    Error loading SSO Token", "missing": "kubelogin for context \"missing\" can't run (no such file or directory)"}[name]
		if !strings.Contains(got, want) {
			t.Errorf("%s: %q, want %q", name, got, want)
		}
	}
}
