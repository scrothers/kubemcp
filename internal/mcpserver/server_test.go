package mcpserver

import (
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/glob"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

type env struct {
	srv *Server
	api *kubetest.FakeAPI
	cs  *mcp.ClientSession
}

// clientOptions lets a test customize the MCP client, e.g. to answer
// elicitation requests.
type clientOptions = mcp.ClientOptions

func newEnv(t *testing.T, opts ...Option) *env {
	t.Helper()
	return newEnvWithClient(t, nil, opts...)
}

func newEnvWithClient(t *testing.T, copts *clientOptions, opts ...Option) *env {
	t.Helper()
	api := kubetest.NewFakeAPI(t)
	opts = append([]Option{WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))}, opts...)
	srv, err := New(kubetest.Backends(t, api), opts...)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	srv.Now = func() time.Time { return kubetest.FixedNow }
	return &env{srv: srv, api: api, cs: kubetest.Connect(t, srv.MCP(), copts)}
}

func (e *env) tools(t *testing.T) map[string]*mcp.Tool {
	t.Helper()
	return kubetest.Tools(t, e.cs)
}

func TestNewValidates(t *testing.T) {
	t.Parallel()
	if _, err := New(nil); !errors.Is(err, ErrNoBackends) {
		t.Errorf("New(nil) = %v, want ErrNoBackends", err)
	}
	b := &Backend{Name: "a", Catalog: kubetest.NewFakeCatalog()}
	if _, err := New([]*Backend{b, b}); err == nil {
		t.Error("New(duplicate) error = nil")
	}
}

func TestReadOnlyToolSurface(t *testing.T) {
	t.Parallel()
	tools := newEnv(t).tools(t)
	for _, name := range []string{"get", "describe", "logs", "explain", "api_resources", "events"} {
		tool, ok := tools[name]
		if !ok {
			t.Errorf("tool %s missing", name)
			continue
		}
		if !tool.Annotations.ReadOnlyHint {
			t.Errorf("%s not marked read-only", name)
		}
		if !strings.HasPrefix(tool.Description, "Like `kubectl") {
			t.Errorf("%s description doesn't anchor on kubectl: %q", name, tool.Description)
		}
	}
	for _, name := range []string{"apply", "delete", "scale"} {
		if _, ok := tools[name]; ok {
			t.Errorf("write tool %s registered without WithAllowWrite", name)
		}
	}
}

func TestToolPrefix(t *testing.T) {
	t.Parallel()
	tools := newEnv(t, WithToolPrefix("k8s_")).tools(t)
	if _, ok := tools["k8s_get"]; !ok {
		t.Errorf("prefixed tool missing; have %v", tools)
	}
	if _, ok := tools["get"]; ok {
		t.Error("unprefixed tool registered alongside prefix")
	}
}

func TestWritableInstructions(t *testing.T) {
	t.Parallel()
	e := newEnv(t, WithWritable(glob.Set{glob.MustCompile("kind-*")}))
	if _, ok := e.tools(t)["delete"]; !ok {
		t.Fatal("write tools missing with WithWritable")
	}
	got := e.cs.InitializeResult().Instructions
	for _, want := range []string{"empty (read-only)", "Writes are allowed only to contexts matching kind-*"} {
		if !strings.Contains(got, want) {
			t.Errorf("instructions lack %q:\n%s", want, got)
		}
	}
	all := newEnv(t, WithAllowWrite(true)).cs.InitializeResult().Instructions
	if strings.Contains(all, "read-only") && !strings.Contains(all, "Write tools are enabled") {
		t.Errorf("WithAllowWrite(true) instructions:\n%s", all)
	}
	if strings.Contains(all, "Writes are allowed only") {
		t.Errorf("WithAllowWrite(true) mentions patterns:\n%s", all)
	}
	if _, ok := newEnv(t, WithAllowWrite(true), WithAllowWrite(false)).tools(t)["delete"]; ok {
		t.Error("WithAllowWrite(false) still registers write tools")
	}
}

func TestChangesResourceMatchesTool(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET table /api/v1/namespaces/default/configmaps", `{"kind":"Table","apiVersion":"meta.k8s.io/v1","columnDefinitions":[{"name":"Name"}],"rows":[{"cells":["app"],"object":{"metadata":{"name":"app","namespace":"default","creationTimestamp":"2026-12-01T00:00:00Z","managedFields":[{"manager":"kubectl-edit","operation":"Update","time":"2026-12-10T11:45:00Z","fieldsType":"FieldsV1","fieldsV1":{"f:data":{"f:log.level":{}}}}]}}}]}`)
	fromTool, isErr := kubetest.Call(t, e.cs, "changes", map[string]any{"since": "2h"})
	if isErr {
		t.Fatal(fromTool)
	}
	fromResource, mime, err := kubetest.ReadResource(t, e.cs, "k8s://kind-test/changes/default?since=2h")
	if err != nil {
		t.Fatal(err)
	}
	if mime != "text/plain" || fromResource != fromTool || !strings.Contains(fromResource, "updated data.log.level") {
		t.Errorf("resource (%s) differs from the tool:\n%s\n---\n%s", mime, fromResource, fromTool)
	}
}
