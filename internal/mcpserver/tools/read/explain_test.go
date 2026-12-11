package read

import (
	"context"
	"errors"
	"testing"

	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/openapi"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/schema"
)

const widgetOpenAPI = `{"components":{"schemas":{
  "com.example.v1.Widget":{"type":"object","description":"A widget.",
    "x-kubernetes-group-version-kind":[{"group":"example.com","version":"v1","kind":"Widget"}],
    "properties":{"spec":{"type":"object","description":"Desired state.","properties":{
      "color":{"type":"string","description":"Paint color."},
      "trim":{"type":"object","properties":{"finish":{"type":"string"}}}}}}}
}}}`

type staticGV struct{ body string }

func (g staticGV) SchemaWithContext(context.Context, string) ([]byte, error) {
	return []byte(g.body), nil
}

func (staticGV) ServerRelativeURL() string { return "" }

type staticOpenAPI map[string]openapi.GroupVersionWithContext

func (c staticOpenAPI) PathsWithContext(context.Context) (map[string]openapi.GroupVersionWithContext, error) {
	return c, nil
}

type failingSchemas struct{ err error }

func (f failingSchemas) Lookup(context.Context, k8sschema.GroupVersionKind) (*schema.Schema, error) {
	return nil, f.err
}

func explainEnv(t *testing.T, src kube.SchemaSource) *env {
	t.Helper()
	e := newEnv(t)
	e.srv.Clusters.All()[0].Schemas = src
	return e
}

func TestExplain(t *testing.T) {
	t.Parallel()
	e := explainEnv(t, schema.New(staticOpenAPI{"apis/example.com/v1": staticGV{widgetOpenAPI}}))
	runToolCases(t, e, "explain", []toolCase{
		{Name: "kind", Args: map[string]any{"resource": "widget"}, Want: []string{"RESOURCE: widgets (namespaced, crd)", "COLUMNS:  Color", "CRD:      k8s://kind-test/crds/widgets.example.com", "KIND:     Widget", "spec <object> …"}, NotWant: []string{"color <string>"}},
		{Name: "field path", Args: map[string]any{"resource": "widgets.spec.color"}, Want: []string{"FIELD:    spec.color <string>", "Paint color."}},
		{Name: "group-qualified path", Args: map[string]any{"resource": "widgets.example.com.spec"}, Want: []string{"FIELD:    spec <object>", "color <string>"}},
		{Name: "api version", Args: map[string]any{"resource": "widget.spec", "apiVersion": "example.com/v1"}, Want: []string{"FIELD:    spec <object>"}},
		{Name: "recursive", Args: map[string]any{"resource": "widget", "recursive": true}, Want: []string{"finish <string>"}},
		{Name: "depth", Args: map[string]any{"resource": "widget", "depth": 2}, Want: []string{"color <string>", "trim <object> …"}},
		{Name: "bad field", Args: map[string]any{"resource": "widget.spec.nope"}, WantErr: true, Want: []string{"no such field"}},
		{Name: "no schema for builtin", Args: map[string]any{"resource": "pods"}, Want: []string{"RESOURCE: pods (namespaced, builtin)", "SHORT:    po", "SUBRES:   ephemeralcontainers, eviction, exec, log, status", "publishes no OpenAPI schema"}},
		{Name: "unknown kind", Args: map[string]any{"resource": "gizmo.spec"}, WantErr: true, Want: []string{"no such kind"}},
		{Name: "bad api version", Args: map[string]any{"resource": "widget", "apiVersion": "a/b/c"}, WantErr: true},
		{Name: "api version miss", Args: map[string]any{"resource": "widget", "apiVersion": "example.com/v9"}, WantErr: true},
		{Name: "unknown context", Args: map[string]any{"resource": "widget", "context": "nope"}, WantErr: true},
		{Name: "context not ready", Args: map[string]any{"resource": "widget", "context": "empty"}, WantErr: true, Want: []string{"has not succeeded"}},
	})
}

func TestExplainSchemaStates(t *testing.T) {
	t.Parallel()
	e := explainEnv(t, schema.New(staticOpenAPI{}))
	got, _ := e.call(t, "explain", map[string]any{"resource": "widget"})
	kubetest.WantContains(t, got, schemaPendingNote)

	e = explainEnv(t, failingSchemas{err: errors.New("openapi down")})
	if got, isErr := e.call(t, "explain", map[string]any{"resource": "widget"}); !isErr {
		t.Errorf("lookup failure not an error: %s", got)
	}

	e = explainEnv(t, nil)
	got, _ = e.call(t, "explain", map[string]any{"resource": "nodes.metrics.k8s.io"})
	kubetest.WantContains(t, got, "cluster-scoped, aggregated", "No schema source configured.")
}

func TestExplainAmbiguous(t *testing.T) {
	t.Parallel()
	b := &kube.Backend{Name: "x", Catalog: kubetest.NewFakeCatalog(
		kubetest.K("a.io", "v1", "Thing", "things", true, kubetest.WithSource(2)),
		kubetest.K("b.io", "v1", "Thing", "things", true, kubetest.WithSource(2)),
	)}
	clusters, err := kube.NewClusters([]*kube.Backend{b})
	if err != nil {
		t.Fatal(err)
	}
	base := tools.NewBase(clusters)
	srv := New(&base)
	if _, _, err := srv.explainTarget(b, "things.spec", ""); err == nil {
		t.Error("ambiguous kind resolved")
	}
}
