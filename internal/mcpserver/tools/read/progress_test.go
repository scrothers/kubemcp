package read

import (
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

func newProgressEnv(t *testing.T) (*env, *kubetest.ProgressLog) {
	t.Helper()
	log := &kubetest.ProgressLog{}
	e := newEnvWithClient(t, &mcp.ClientOptions{ProgressNotificationHandler: log.Handle}, func(b *tools.Base) { b.Poll = 5 * time.Millisecond })
	return e, log
}

func TestProgress(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, tool string
		args       map[string]any
		want       string
	}{
		{name: "wait", tool: "wait", args: map[string]any{"resource": "pod/web-1", "for": "condition=Ready", "timeout": "40ms"}, want: "waiting for pod/web-1: condition=Ready"},
		{name: "rollout", tool: "rollout", args: map[string]any{"action": "status", "resource": "deploy/web", "timeout": "40ms"}, want: `Waiting for deployment "web" spec update to be observed`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, log := newProgressEnv(t)
			kubetest.CallWithProgress(t, e.cs, tc.tool, tc.args)
			kubetest.WantContains(t, log.Messages(), tc.want)
			if bad := log.Bad(); bad != "" {
				t.Error(bad)
			}
		})
	}
}

// Without a progress token, nothing is reported.
func TestNoProgressWithoutToken(t *testing.T) {
	t.Parallel()
	e, log := newProgressEnv(t)
	e.call(t, "wait", map[string]any{"resource": "pod/web-1", "for": "condition=Ready", "timeout": "20ms"})
	if got := log.Messages(); got != "" {
		t.Errorf("progress without a token: %q", got)
	}
}
