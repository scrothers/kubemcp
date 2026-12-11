package prompts

import (
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools/read"
)

// env is the prompts on an in-memory MCP client.
type env struct {
	srv *Server
	api *kubetest.FakeAPI
	cs  *mcp.ClientSession
}

func newEnv(t *testing.T, opts ...func(*tools.Base)) *env {
	t.Helper()
	api := kubetest.NewFakeAPI(t)
	base := tools.NewBase(kubetest.Clusters(t, api))
	base.Now = func() time.Time { return kubetest.FixedNow }
	for _, o := range opts {
		o(&base)
	}
	s := New(read.New(&base))
	srv := mcp.NewServer(&mcp.Implementation{Name: "kubemcp-test", Version: "test"}, nil)
	s.Register(srv)
	return &env{srv: s, api: api, cs: kubetest.Connect(t, srv, nil)}
}

func withPrefix(b *tools.Base) { b.Prefix = "k8s_" }
