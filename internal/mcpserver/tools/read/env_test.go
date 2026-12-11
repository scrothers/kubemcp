package read

import (
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

// env is the read tools served to an in-memory MCP client.
type env struct {
	srv *Tools
	api *kubetest.FakeAPI
	cs  *mcp.ClientSession
}

type toolCase = kubetest.ToolCase

// newEnv serves the read tools, rollout without restart, against a fake
// API server. opts adjust the shared tool state before registration.
func newEnv(t *testing.T, opts ...func(*tools.Base)) *env {
	t.Helper()
	return newEnvWithClient(t, nil, opts...)
}

func newEnvWithClient(t *testing.T, copts *mcp.ClientOptions, opts ...func(*tools.Base)) *env {
	t.Helper()
	api := kubetest.NewFakeAPI(t)
	base := tools.NewBase(kubetest.Clusters(t, api))
	base.Now = func() time.Time { return kubetest.FixedNow }
	for _, o := range opts {
		o(&base)
	}
	s := New(&base)
	srv := mcp.NewServer(&mcp.Implementation{Name: "kubemcp-test", Version: "test"}, nil)
	s.Register(srv)
	s.RegisterRollout(srv, nil)
	return &env{srv: s, api: api, cs: kubetest.Connect(t, srv, copts)}
}

func revealSecrets(b *tools.Base) { b.RevealSecrets = true }

// call invokes a tool and returns its text and whether it was an error.
func (e *env) call(t *testing.T, tool string, args map[string]any) (string, bool) {
	t.Helper()
	return kubetest.Call(t, e.cs, tool, args)
}

func runToolCases(t *testing.T, e *env, tool string, cases []toolCase) {
	t.Helper()
	kubetest.RunToolCases(t, e.cs, tool, cases)
}

func (e *env) tools(t *testing.T) map[string]*mcp.Tool {
	t.Helper()
	return kubetest.Tools(t, e.cs)
}
