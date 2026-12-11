package write

import (
	"io"
	"maps"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/glob"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools/read"
)

// env is the read and write tools, as --allow-write serves them, on an
// in-memory MCP client.
type env struct {
	srv *Tools
	api *kubetest.FakeAPI
	cs  *mcp.ClientSession
}

type toolCase = kubetest.ToolCase

type clientOptions = mcp.ClientOptions

func newEnv(t *testing.T, opts ...func(*tools.Base)) *env {
	t.Helper()
	return newEnvWithClient(t, nil, opts...)
}

func newEnvWithClient(t *testing.T, copts *clientOptions, opts ...func(*tools.Base)) *env {
	t.Helper()
	api := kubetest.NewFakeAPI(t)
	api.Handle(accessReviewPath, allowAll)
	base := tools.NewBase(kubetest.Clusters(t, api))
	base.Clusters.SetWritable(glob.Set{glob.MustCompile("*")})
	base.Now = func() time.Time { return kubetest.FixedNow }
	for _, o := range opts {
		o(&base)
	}
	r := read.New(&base)
	s := New(&base, r)
	t.Cleanup(s.Close)
	srv := mcp.NewServer(&mcp.Implementation{Name: "kubemcp-test", Version: "test"}, nil)
	r.Register(srv)
	s.Register(srv)
	return &env{srv: s, api: api, cs: kubetest.Connect(t, srv, copts)}
}

// confirming are the tools that ask before they write.
var confirming = map[string]bool{
	"apply": true, "create": true, "patch": true, "label": true, "annotate": true, "delete": true,
	"scale": true, "rollout": true, "cordon": true, "uncordon": true, "drain": true, "debug": true,
}

// withConfirm adds confirm: true to a write tool's arguments unless they
// set it, as a model does once the user has approved. A test of the
// confirmation itself sets confirm explicitly.
func withConfirm(tool string, args map[string]any) map[string]any {
	if _, set := args["confirm"]; set || !confirming[tool] {
		return args
	}
	out := maps.Clone(args)
	if out == nil {
		out = map[string]any{}
	}
	out["confirm"] = true
	return out
}

// call invokes a tool and returns its text and whether it was an error.
func (e *env) call(t *testing.T, tool string, args map[string]any) (string, bool) {
	t.Helper()
	return kubetest.Call(t, e.cs, tool, withConfirm(tool, args))
}

func (e *env) tools(t *testing.T) map[string]*mcp.Tool {
	t.Helper()
	return kubetest.Tools(t, e.cs)
}

func runToolCases(t *testing.T, e *env, tool string, cases []toolCase) {
	t.Helper()
	cases = slices.Clone(cases)
	for i := range cases {
		cases[i].Args = withConfirm(tool, cases[i].Args)
	}
	kubetest.RunToolCases(t, e.cs, tool, cases)
}

func revealSecrets(b *tools.Base) { b.RevealSecrets = true }

// writableOnly allows writes only to contexts matching patterns.
func writableOnly(patterns ...string) func(*tools.Base) {
	return func(b *tools.Base) {
		set, err := glob.CompileAll(patterns...)
		if err != nil {
			panic(err)
		}
		b.Clusters.SetWritable(set)
	}
}

const accessReviewPath = "POST json /apis/authorization.k8s.io/v1/selfsubjectaccessreviews"

// allowAll answers every SelfSubjectAccessReview as allowed.
func allowAll(w http.ResponseWriter, _ *http.Request) {
	_, _ = io.WriteString(w, `{"kind":"SelfSubjectAccessReview","apiVersion":"authorization.k8s.io/v1","status":{"allowed":true}}`)
}

// denyVerb answers a SelfSubjectAccessReview as denied for one verb, and as
// allowed otherwise.
func denyVerb(verb string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"verb":"`+verb+`"`) {
			_, _ = io.WriteString(w, `{"kind":"SelfSubjectAccessReview","apiVersion":"authorization.k8s.io/v1","status":{"allowed":false,"reason":"RBAC: no rule allows it"}}`)
			return
		}
		allowAll(w, r)
	}
}

// writes returns the requests that changed something: neither RBAC reviews
// nor server-side dry runs.
func (e *env) writes() []kubetest.RecordedRequest {
	var out []kubetest.RecordedRequest
	for _, r := range e.api.Recorded() {
		if !isReview(r) && !isDryRun(r) {
			out = append(out, r)
		}
	}
	return out
}

// dryRuns returns the server-side dry-run requests.
func (e *env) dryRuns() []kubetest.RecordedRequest {
	var out []kubetest.RecordedRequest
	for _, r := range e.api.Recorded() {
		if isDryRun(r) {
			out = append(out, r)
		}
	}
	return out
}

func isReview(r kubetest.RecordedRequest) bool {
	return strings.Contains(r.Path, "selfsubjectaccessreviews")
}

// isDryRun reports whether a request asks for a server-side dry run, in its
// query or, for deletes and evictions, in the options it carries.
func isDryRun(r kubetest.RecordedRequest) bool {
	return strings.Contains(r.Query, "dryRun=All") || strings.Contains(r.Body, `"dryRun":["All"]`)
}
