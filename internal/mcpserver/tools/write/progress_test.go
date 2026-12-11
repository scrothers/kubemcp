package write

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"k8s.io/client-go/rest"
)

func newProgressEnv(t *testing.T) (*env, *fakeStreamer, *kubetest.ProgressLog) {
	t.Helper()
	log := &kubetest.ProgressLog{}
	e := newEnvWithClient(t, &clientOptions{ProgressNotificationHandler: log.Handle})
	e.srv.Poll = 5 * time.Millisecond
	f := &fakeStreamer{untarred: map[string]string{}}
	e.srv.streams = f
	e.srv.Clusters.All()[0].Config = &rest.Config{}
	return e, f, log
}

func TestProgress(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, tool string
		args       map[string]any
		setup      func(*fakeStreamer)
		want       string
	}{
		{name: "exec", tool: "exec", args: map[string]any{"resource": "web-1", "command": []string{"sleep"}, "timeout": "40ms"}, want: "running sleep in pod/web-1"},
		{
			name: "cp", tool: "cp", args: map[string]any{"src": "web-1:/etc/conf"},
			setup: func(f *fakeStreamer) {
				f.tarDelay = 40 * time.Millisecond
				f.tarOut = makeTar(t, tarEntry{name: "conf", body: "x"})
			},
			want: "copied 0 bytes from web-1:/etc/conf to ",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, f, log := newProgressEnv(t)
			if tc.setup != nil {
				tc.setup(f)
			}
			if tc.tool == "cp" {
				tc.args["dst"] = filepath.Join(t.TempDir(), "conf")
			}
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
	e, _, log := newProgressEnv(t)
	e.call(t, "exec", map[string]any{"resource": "web-1", "command": []string{"sleep"}, "timeout": "20ms"})
	if got := log.Messages(); got != "" {
		t.Errorf("progress without a token: %q", got)
	}
}
