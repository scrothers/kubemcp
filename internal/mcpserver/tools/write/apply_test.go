package write

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

// applyEcho answers a server-side apply by returning the applied object,
// as the API server would for a manager that owns every field.
func applyEcho(w http.ResponseWriter, r *http.Request) {
	var obj map[string]any
	body, _ := io.ReadAll(r.Body)
	if err := json.Unmarshal(body, &obj); err != nil {
		kubetest.WriteStatus(w, http.StatusBadRequest, "BadRequest", "not JSON")
		return
	}
	meta, _ := obj["metadata"].(map[string]any)
	meta["resourceVersion"] = "2"
	meta["managedFields"] = []any{map[string]any{"manager": FieldManager}}
	_ = json.NewEncoder(w).Encode(obj)
}

func cmLive(name, value string) string {
	return `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"` + name + `","namespace":"default","uid":"u1","resourceVersion":"1",
		"creationTimestamp":"2026-12-10T11:00:00Z","managedFields":[{"manager":"other"}]},"data":{"a":"` + value + `"}}`
}

func cmManifest(name, value string) string {
	return "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: " + name + "\ndata:\n  a: \"" + value + "\"\n"
}

func newWriteEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	for _, p := range []string{
		"/api/v1/namespaces/default/configmaps/new",
		"/api/v1/namespaces/default/configmaps/same",
		"/api/v1/namespaces/default/configmaps/changed",
		"/api/v1/namespaces/team/configmaps/new",
		"/api/v1/namespaces/default/secrets/db",
		"/api/v1/namespaces/scratch",
		"/apis/apiextensions.k8s.io/v1/customresourcedefinitions/gadgets.example.com",
	} {
		e.api.Handle("PATCH json "+p, applyEcho)
	}
	e.api.Route("GET json /api/v1/namespaces/default/configmaps/same", cmLive("same", "1"))
	e.api.Route("GET json /api/v1/namespaces/default/configmaps/changed", cmLive("changed", "0"))
	e.api.Handle("PATCH json /api/v1/namespaces/default/configmaps/owned", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusConflict, "Conflict", "Apply failed with 1 conflict: conflict with other: .data.a")
	})
	return e
}

func TestWriteToolSurface(t *testing.T) {
	t.Parallel()
	tools := newWriteEnv(t).tools(t)
	apply, ok := tools["apply"]
	if !ok {
		t.Fatal("apply missing with WithAllowWrite")
	}
	if apply.Annotations.ReadOnlyHint {
		t.Error("apply marked read-only")
	}
}

func TestApply(t *testing.T) {
	t.Parallel()
	e := newWriteEnv(t)
	runToolCases(t, e, "apply", []toolCase{
		{Name: "created", Args: map[string]any{"manifest": cmManifest("new", "1")}, Want: []string{"configmap/new created\n"}},
		{Name: "unchanged", Args: map[string]any{"manifest": cmManifest("same", "1")}, Want: []string{"configmap/same unchanged"}},
		{Name: "configured", Args: map[string]any{"manifest": cmManifest("changed", "1")}, Want: []string{"configmap/changed configured"}},
		{Name: "dry run", Args: map[string]any{"manifest": cmManifest("new", "1"), "dryRun": true}, Want: []string{"configmap/new created (server dry run)"}},
		{Name: "namespace flag", Args: map[string]any{"manifest": cmManifest("new", "1"), "namespace": "team"}, Want: []string{"configmap/new created"}},
		{Name: "cluster scoped", Args: map[string]any{"manifest": "apiVersion: v1\nkind: Namespace\nmetadata: {name: scratch, namespace: ignored}\n"}, Want: []string{"namespace/scratch created"}},
		{Name: "multi doc one bad", Args: map[string]any{"manifest": cmManifest("new", "1") + "---\napiVersion: v9\nkind: Gizmo\nmetadata: {name: g}\n"}, WantErr: true, NotWant: []string{"configmap/new created"}, Want: []string{
			"nothing was applied", `gizmo/g: no matches for kind "Gizmo" in version "v9"`,
		}},
		{Name: "crd first and pending kind", Args: map[string]any{"manifest": "apiVersion: example.com/v2\nkind: Gadget\nmetadata: {name: g}\n---\n" +
			"apiVersion: apiextensions.k8s.io/v1\nkind: CustomResourceDefinition\nmetadata: {name: gadgets.example.com}\n"}, WantErr: true, Want: []string{
			"nothing was applied", "gadget/g: no matches for kind", "may not be served yet",
		}},
		{Name: "namespace mismatch", Args: map[string]any{"manifest": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: x, namespace: a}\n", "namespace": "b"}, WantErr: true, Want: []string{"does not match the namespace"}},
		{Name: "no patch verb", Args: map[string]any{"manifest": "apiVersion: v1\nkind: Binding\nmetadata: {name: x}\n"}, WantErr: true, Want: []string{"does not support patch"}},
		{Name: "conflict hint", Args: map[string]any{"manifest": cmManifest("owned", "1")}, WantErr: true, Want: []string{"conflict with other", "forceConflicts"}},
		{Name: "get failure", Args: map[string]any{"manifest": "apiVersion: v1\nkind: Pod\nmetadata: {name: boom}\n"}, WantErr: true, Want: []string{"dry run was rejected", "pod/boom"}},
		{Name: "bad manifest", Args: map[string]any{"manifest": "kind: ConfigMap\n"}, WantErr: true, Want: []string{"missing apiVersion"}},
		{Name: "unknown context", Args: map[string]any{"manifest": cmManifest("new", "1"), "context": "nope"}, WantErr: true},
		{Name: "context not ready", Args: map[string]any{"manifest": cmManifest("new", "1"), "context": "empty"}, WantErr: true, Want: []string{"has not succeeded"}},
	})
}

func TestApplyRequest(t *testing.T) {
	t.Parallel()
	e := newWriteEnv(t)
	man := "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: new\n  managedFields: [{manager: x}]\n"
	if got, isErr := e.call(t, "apply", map[string]any{"manifest": man, "forceConflicts": true, "dryRun": true}); isErr {
		t.Fatalf("apply: %s", got)
	}
	reqs := e.dryRuns()
	if len(reqs) != 1 || len(e.writes()) != 0 {
		t.Fatalf("requests = %+v, want one dry-run PATCH and no write", e.api.Recorded())
	}
	r := reqs[0]
	for _, want := range []string{"fieldManager=kubemcp", "force=true", "dryRun=All"} {
		if !strings.Contains(r.Query, want) {
			t.Errorf("query %q missing %s", r.Query, want)
		}
	}
	if r.ContentType != "application/apply-patch+yaml" {
		t.Errorf("content type = %q", r.ContentType)
	}
	if strings.Contains(r.Body, "managedFields") || !strings.Contains(r.Body, `"namespace":"default"`) {
		t.Errorf("body = %s", r.Body)
	}
}

func TestDiff(t *testing.T) {
	t.Parallel()
	e := newWriteEnv(t)
	runToolCases(t, e, "diff", []toolCase{
		{Name: "change", Args: map[string]any{"manifest": cmManifest("changed", "1")}, Want: []string{
			"--- live/default/configmap/changed\n+++ merged/default/configmap/changed\n", "-  a: \"0\"\n+  a: \"1\"\n",
		}, NotWant: []string{"resourceVersion", "managedFields", "uid"}},
		{Name: "new object", Args: map[string]any{"manifest": cmManifest("new", "1")}, Want: []string{"@@ -0,0 +1,", "+kind: ConfigMap"}},
		{Name: "unchanged", Args: map[string]any{"manifest": cmManifest("same", "1")}, Want: []string{"No differences."}},
		{Name: "secret marked", Args: map[string]any{"manifest": "apiVersion: v1\nkind: Secret\nmetadata: {name: db}\ndata: {password: c2VjcmV0, user: YWRtaW4=}\n"}, Want: []string{
			"-  password: '<redacted: 7 bytes>'", "+  password: '<redacted: 6 bytes, changed>'", "+  user: '<redacted: 5 bytes>'",
		}, NotWant: []string{"c2VjcmV0", "aHVudGVyMg"}},
		{Name: "errors inline", Args: map[string]any{"manifest": cmManifest("owned", "1")}, WantErr: true, Want: []string{"Error: configmap/owned"}},
		{Name: "item error", Args: map[string]any{"manifest": "apiVersion: v9\nkind: Gizmo\nmetadata: {name: g}\n"}, WantErr: true},
		{Name: "get failure", Args: map[string]any{"manifest": "apiVersion: v1\nkind: Pod\nmetadata: {name: boom}\n"}, WantErr: true},
		{Name: "bad manifest", Args: map[string]any{"manifest": ""}, WantErr: true},
	})
}

func TestDiffRevealSecrets(t *testing.T) {
	t.Parallel()
	e := newEnv(t, revealSecrets)
	e.api.Handle("PATCH json /api/v1/namespaces/default/secrets/db", applyEcho)
	got, _ := e.call(t, "diff", map[string]any{"manifest": "apiVersion: v1\nkind: Secret\nmetadata: {name: db}\ndata: {password: c2VjcmV0}\n"})
	kubetest.WantContains(t, got, "-  password: aHVudGVyMg==", "+  password: c2VjcmV0")
}
