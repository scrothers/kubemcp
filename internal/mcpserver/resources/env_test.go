package resources

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

// env is the resources, served as kubemcp serves them, on an in-memory MCP
// client.
type env struct {
	srv     *Server
	api     *kubetest.FakeAPI
	cs      *mcp.ClientSession
	changes *changesRecorder
}

type clientOptions = mcp.ClientOptions

func newEnv(t *testing.T) *env {
	t.Helper()
	return newEnvWithClient(t, nil)
}

func newEnvWithClient(t *testing.T, copts *clientOptions) *env {
	t.Helper()
	api := kubetest.NewFakeAPI(t)
	s := New(kubetest.Clusters(t, api))
	s.Now = func() time.Time { return kubetest.FixedNow }
	s.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	t.Cleanup(s.Close)
	changes := &changesRecorder{}
	s.Changes = changes.render
	srv := mcp.NewServer(&mcp.Implementation{Name: "kubemcp-test", Version: "test"}, &mcp.ServerOptions{
		SubscribeHandler:   s.Subscribe,
		UnsubscribeHandler: s.Unsubscribe,
		SetCacheable:       func(_ context.Context, _ mcp.Request, c *mcp.Cacheable) { c.CacheScope = "private" },
	})
	s.Register(srv)
	return &env{srv: s, api: api, cs: kubetest.Connect(t, srv, copts), changes: changes}
}

func newResourceEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	kubetest.ResourceRoutes(e.api)
	return e
}

func (e *env) read(t *testing.T, uri string) (string, string, error) {
	t.Helper()
	return kubetest.ReadResource(t, e.cs, uri)
}
