package read

import (
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/registry"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestGet(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	runToolCases(t, e, "get", []toolCase{
		{Name: "table default namespace", Args: map[string]any{"resource": "po"}, Want: []string{"NAME", "READY", "web-1", "1/1"}, NotWant: []string{"NODE"}},
		{Name: "wide", Args: map[string]any{"resource": "pods", "output": "wide"}, Want: []string{"NODE", "node-a"}},
		{Name: "all namespaces with paging", Args: map[string]any{"resource": "pods", "allNamespaces": true}, Want: []string{"NAMESPACE", "prod", "continue=next-page"}},
		{Name: "named", Args: map[string]any{"resource": "pods web-1"}, Want: []string{"web-1", "1/1"}},
		{Name: "slash form", Args: map[string]any{"resource": "pod/web-1"}, Want: []string{"web-1"}},
		{Name: "partial not found", Args: map[string]any{"resource": "pods web-1 gone"}, Want: []string{"web-1", `Error: pods "gone" not found in namespace default`}},
		{Name: "all not found", Args: map[string]any{"resource": "pod/gone"}, WantErr: true, Want: []string{`pods "gone" not found`}},
		{Name: "multiple types prefix names", Args: map[string]any{"resource": "pods,secrets"}, Want: []string{"pod/web-1", "secret/db", "Opaque"}},
		{Name: "name output", Args: map[string]any{"resource": "pods", "output": "name"}, Want: []string{"pod/web-1"}, NotWant: []string{"READY"}},
		{Name: "yaml single", Args: map[string]any{"resource": "pod/web-1", "output": "yaml"}, Want: []string{"kind: Pod", "name: web-1"}, NotWant: []string{"managedFields", "kind: List"}},
		{Name: "yaml list", Args: map[string]any{"resource": "pods", "output": "yaml"}, Want: []string{"kind: List", "continue: more", "name: web-1"}},
		{Name: "json", Args: map[string]any{"resource": "pods", "output": "json"}, Want: []string{`"items"`}},
		{Name: "jsonpath list", Args: map[string]any{"resource": "pods", "output": "jsonpath={.items[*].metadata.name}"}, Want: []string{"web-1", "More results: call again with continue=more"}, NotWant: []string{"kind"}},
		{Name: "jsonpath single", Args: map[string]any{"resource": "pod/web-1", "output": "jsonpath=.metadata.name"}, Want: []string{"web-1"}, NotWant: []string{"continue"}},
		{Name: "jsonpath partial", Args: map[string]any{"resource": "pods web-1 gone", "output": "jsonpath={.items[*].metadata.name}"}, Want: []string{"web-1", `Error: pods "gone" not found`}},
		{Name: "jsonpath secret redacted", Args: map[string]any{"resource": "secret/db", "output": "jsonpath={.data}"}, Want: []string{"<redacted: 7 bytes>"}, NotWant: []string{"aHVudGVyMg"}},
		{Name: "jsonpath bad", Args: map[string]any{"resource": "pods", "output": "jsonpath={.items[}"}, WantErr: true, Want: []string{"jsonpath"}},
		{Name: "custom columns", Args: map[string]any{"resource": "pods", "output": "custom-columns=NAME:.metadata.name,MISSING:.spec.nope"}, Want: []string{"NAME", "MISSING", "web-1", "<none>"}},
		{Name: "custom columns bad", Args: map[string]any{"resource": "pods", "output": "custom-columns=NAME"}, WantErr: true, Want: []string{"NAME:PATH"}},
		{Name: "template not found", Args: map[string]any{"resource": "pod/gone", "output": "jsonpath={.metadata.name}"}, WantErr: true, Want: []string{"not found"}},
		{Name: "template empty list", Args: map[string]any{"resource": "widgets", "output": "jsonpath={.items[*].metadata.name}"}},
		{Name: "secret redacted", Args: map[string]any{"resource": "secret/db", "output": "yaml"}, Want: []string{"<redacted: 7 bytes>"}, NotWant: []string{"aHVudGVyMg"}},
		{Name: "yaml not found", Args: map[string]any{"resource": "pod/gone", "output": "yaml"}, WantErr: true, Want: []string{"not found"}},
		{Name: "yaml list error", Args: map[string]any{"resource": "pods", "output": "yaml", "continue": "boom"}, WantErr: true},
		{Name: "aggregated fallback", Args: map[string]any{"resource": "nodes.metrics.k8s.io"}, Want: []string{"NAME", "AGE", "node-a", "2d"}},
		{Name: "empty", Args: map[string]any{"resource": "widgets"}, Want: []string{"No resources found in default namespace."}},
		{Name: "unknown kind", Args: map[string]any{"resource": "gizmos"}, WantErr: true, Want: []string{"no such kind"}},
		{Name: "unsupported verb", Args: map[string]any{"resource": "bindings"}, WantErr: true, Want: []string{"does not support list"}},
		{Name: "bad format", Args: map[string]any{"resource": "pods", "output": "xml"}, WantErr: true, Want: []string{"unknown format"}},
		{Name: "names with selector", Args: map[string]any{"resource": "pods web-1", "selector": "app=web"}, WantErr: true, Want: []string{"selector"}},
		{Name: "continue multi type", Args: map[string]any{"resource": "pods,secrets", "continue": "x"}, WantErr: true, Want: []string{"single resource type"}},
		{Name: "bad args", Args: map[string]any{"resource": "pods,svc web"}, WantErr: true, Want: []string{"single resource type"}},
		{Name: "unknown context", Args: map[string]any{"resource": "pods", "context": "nope"}, WantErr: true, Want: []string{"unknown context", "kind-test, empty"}},
		{Name: "context not ready", Args: map[string]any{"resource": "pods", "context": "empty"}, WantErr: true, Want: []string{"has not succeeded"}},
		{Name: "server error", Args: map[string]any{"resource": "pods", "continue": "boom"}, WantErr: true},
	})
}

func TestGetRevealSecrets(t *testing.T) {
	t.Parallel()
	e := newEnv(t, revealSecrets)
	got, _ := e.call(t, "get", map[string]any{"resource": "secret/db", "output": "yaml"})
	kubetest.WantContains(t, got, "aHVudGVyMg==")
}

func TestAPIResources(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	runToolCases(t, e, "api_resources", []toolCase{
		{Name: "default", Want: []string{"NAME", "SHORTNAMES", "pods", "po", "deployments", "apps/v1", "widgets", "example.com/v1"}, NotWant: []string{"example.com/v1beta1", "SOURCE"}},
		{Name: "wide", Args: map[string]any{"output": "wide"}, Want: []string{"VERBS", "SOURCE", "crd", "aggregated", "all"}},
		{Name: "name", Args: map[string]any{"output": "name"}, Want: []string{"pods\n", "deployments.apps\n"}},
		{Name: "group core", Args: map[string]any{"apiGroup": "core"}, Want: []string{"pods", "namespaces"}, NotWant: []string{"widgets"}},
		{Name: "cluster scoped", Args: map[string]any{"namespaced": false}, Want: []string{"namespaces", "nodes"}, NotWant: []string{"pods"}},
		{Name: "verbs", Args: map[string]any{"verbs": []string{"create"}, "apiGroup": "core"}, Want: []string{"bindings"}},
		{Name: "none", Args: map[string]any{"apiGroup": "nope.io"}, Want: []string{"No resources found."}},
		{Name: "bad format", Args: map[string]any{"output": "yaml"}, WantErr: true},
		{Name: "unknown context", Args: map[string]any{"context": "nope"}, WantErr: true},
	})
}

func TestAPIResourcesReportsFailedGroups(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	cat, _ := e.srv.Clusters.All()[0].Catalog.(*kubetest.FakeCatalog)

	cat.SetSnapshot(registry.NewSnapshotWithFailures(2,
		map[schema.GroupVersion]error{{Group: "metrics.k8s.io", Version: "v1beta1"}: errors.New("the server is currently unable to handle the request")},
		kubetest.TestKinds()...))

	for _, output := range []string{"", "name"} {
		got, _ := e.call(t, "api_resources", map[string]any{"output": output})
		kubetest.WantContains(t, got, "pods", "error: unable to retrieve the complete list of server APIs: metrics.k8s.io/v1beta1: the server is currently unable to handle the request")
	}
	got, _ := e.call(t, "api_resources", map[string]any{"context": "empty"})
	kubetest.WantNotContains(t, got, "error:")
}

func TestEvents(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	runToolCases(t, e, "events", []toolCase{
		{Name: "default", Want: []string{"LAST SEEN", "Warning", "BackOff", "pod/web-1", "Back-off restarting failed container", "5m (x12 over 30m)", "Scheduled"}},
		{Name: "negative limit", Args: map[string]any{"limit": -1}, WantErr: true, Want: []string{"limit must not be negative"}},
		{Name: "limit keeps newest", Args: map[string]any{"limit": 1}, Want: []string{"BackOff"}, NotWant: []string{"Scheduled"}},
		{Name: "types filter", Args: map[string]any{"types": []string{"Normal", "Info"}}, Want: []string{"Scheduled"}, NotWant: []string{"BackOff"}},
		{Name: "single type", Args: map[string]any{"types": []string{"Warning"}}, Want: []string{"BackOff"}},
		{Name: "for object", Args: map[string]any{"for": "po/web-1"}, Want: []string{"BackOff"}},
		{Name: "all namespaces empty", Args: map[string]any{"allNamespaces": true}, Want: []string{"No events found."}},
		{Name: "bad for", Args: map[string]any{"for": "web-1"}, WantErr: true, Want: []string{"TYPE/NAME"}},
		{Name: "unknown kind", Args: map[string]any{"for": "gizmo/x"}, WantErr: true},
		{Name: "unknown context", Args: map[string]any{"context": "nope"}, WantErr: true},
		{Name: "list failure", Args: map[string]any{"namespace": "missing"}, WantErr: true},
	})

	got, _ := e.call(t, "events", nil)
	if strings.Index(got, "Scheduled") > strings.Index(got, "BackOff") {
		t.Errorf("events not oldest-first:\n%s", got)
	}
}

func TestFailedDiscoveryIsExplained(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	cat, _ := e.srv.Clusters.All()[0].Catalog.(*kubetest.FakeCatalog)
	kinds := slices.DeleteFunc(kubetest.TestKinds(), func(k registry.Kind) bool { return k.GVK.Group == "metrics.k8s.io" })
	cat.SetSnapshot(registry.NewSnapshotWithFailures(2,
		map[schema.GroupVersion]error{{Group: "metrics.k8s.io", Version: "v1beta1"}: errors.New("503")}, kinds...))

	got, _ := e.call(t, "top", map[string]any{"resource": "pods"})
	kubetest.WantContains(t, got, "metrics API is registered but failing", "metrics.k8s.io/v1beta1 returned 503")
	kubetest.WantNotContains(t, got, "install metrics-server")

	got, _ = e.call(t, "get", map[string]any{"resource": "podmetrics"})
	kubetest.WantContains(t, got, "no such kind", "discovery failed for metrics.k8s.io/v1beta1 (503): kinds there may be missing")
}

func TestAPIWarningsAreShown(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/pods/web-1", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Add("Warning", `299 - "v1 Pod field spec.foo is deprecated"`)
		_, _ = io.WriteString(w, kubetest.Pod)
	})
	got, isErr := e.call(t, "get", map[string]any{"resource": "pod/web-1", "output": "yaml"})
	if isErr {
		t.Fatal(got)
	}
	kubetest.WantContains(t, got, "name: web-1", "Warning: v1 Pod field spec.foo is deprecated")

	e.api.Handle("GET json /api/v1/namespaces/default/pods/gone", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Add("Warning", `299 - "policy warning"`)
		kubetest.WriteStatus(w, http.StatusNotFound, "NotFound", "pods \"gone\" not found")
	})
	got, _ = e.call(t, "get", map[string]any{"resource": "pod/gone", "output": "yaml"})
	kubetest.WantContains(t, got, "not found", "Warning: policy warning")
}
