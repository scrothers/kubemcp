package write

import (
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

func newLabelEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	e.api.Route("PATCH json /api/v1/namespaces/default/pods/web-1", kubetest.Pod)
	e.api.Route("PATCH json /api/v1/namespaces/default/pods/p0", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"p0"}}`)
	return e
}

func TestLabel(t *testing.T) {
	t.Parallel()
	e := newLabelEnv(t)
	runToolCases(t, e, "label", []toolCase{
		{Name: "add", Args: map[string]any{"resource": "pod web-1", "changes": []string{"tier=frontend"}}, Want: []string{"pod/web-1 labeled\n"}},
		{Name: "same value is a no-op", Args: map[string]any{"resource": "pod/web-1", "changes": []string{"app=web"}}, Want: []string{"pod/web-1 not labeled"}},
		{Name: "overwrite refused", Args: map[string]any{"resource": "pod/web-1", "changes": []string{"app=api"}}, WantErr: true, Want: []string{`"app" already has a value, and overwrite is false`}},
		{Name: "overwrite", Args: map[string]any{"resource": "pod/web-1", "changes": []string{"app=api"}, "overwrite": true}, Want: []string{"pod/web-1 labeled"}},
		{Name: "remove", Args: map[string]any{"resource": "pod/web-1", "changes": []string{"app-"}}, Want: []string{"pod/web-1 labeled"}},
		{Name: "remove missing", Args: map[string]any{"resource": "pod/web-1", "changes": []string{"nope-"}}, Want: []string{`label "nope" not found.`, "pod/web-1 not labeled"}},
		{Name: "selector", Args: map[string]any{"resource": "pods", "selector": "app=web", "changes": []string{"x=y"}, "dryRun": true}, Want: []string{"pod/web-1 labeled (server dry run)"}},
		{Name: "invalid value", Args: map[string]any{"resource": "pod/web-1", "changes": []string{"a=has space"}}, WantErr: true, Want: []string{"invalid label value"}},
		{Name: "invalid key", Args: map[string]any{"resource": "pod/web-1", "changes": []string{"-bad=x"}}, WantErr: true, Want: []string{"invalid label key"}},
		{Name: "malformed", Args: map[string]any{"resource": "pod/web-1", "changes": []string{"justakey"}}, WantErr: true, Want: []string{"KEY=VALUE or KEY-"}},
		{Name: "no changes", Args: map[string]any{"resource": "pod/web-1"}, WantErr: true},
		{Name: "missing object", Args: map[string]any{"resource": "pod/gone", "changes": []string{"a=b"}}, WantErr: true, Want: []string{"not found"}},
		{Name: "needs target", Args: map[string]any{"resource": "pods", "changes": []string{"a=b"}}, WantErr: true, Want: []string{"selector or all"}},
		{Name: "unknown kind", Args: map[string]any{"resource": "gizmo/x", "changes": []string{"a=b"}}, WantErr: true},
	})
}

func TestLabelRequest(t *testing.T) {
	t.Parallel()
	e := newLabelEnv(t)
	e.call(t, "label", map[string]any{"resource": "pod/web-1", "changes": []string{"tier=fe", "app-"}})
	reqs := e.writes()
	if len(reqs) != 1 || reqs[0].Body != `{"metadata":{"labels":{"app":null,"tier":"fe"},"resourceVersion":""}}` {
		t.Errorf("label patch = %+v", reqs)
	}
}

func TestAnnotate(t *testing.T) {
	t.Parallel()
	e := newLabelEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods", podsJSON(1))
	e.api.Route("GET json /api/v1/namespaces/default/pods/p0", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"p0","namespace":"default"}}`)
	runToolCases(t, e, "annotate", []toolCase{
		{Name: "free-form value", Args: map[string]any{"resource": "pod/web-1", "changes": []string{"note=has spaces, and: punctuation"}}, Want: []string{"pod/web-1 annotated"}},
		{Name: "existing refused", Args: map[string]any{"resource": "pod/web-1", "changes": []string{"team=b"}}, WantErr: true, Want: []string{`"team" already has a value,`}},
		{Name: "all", Args: map[string]any{"resource": "pods", "all": true, "changes": []string{"x=y"}}, Want: []string{"pod/p0 annotated"}},
		{Name: "patch fails", Args: map[string]any{"resource": "deploy/web", "changes": []string{"x=y"}}, WantErr: true, Want: []string{"dry run was rejected", "deployment.apps/web"}},
	})
	e = newLabelEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/configmaps", `{"kind":"ConfigMapList","apiVersion":"v1","metadata":{},"items":[]}`)
	got, _ := e.call(t, "annotate", map[string]any{"resource": "cm", "all": true, "changes": []string{"x=y"}})
	if !strings.Contains(got, "No resources found.") {
		t.Errorf("empty all = %q", got)
	}
}
