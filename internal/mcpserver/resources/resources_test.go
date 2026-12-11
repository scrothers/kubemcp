package resources

import (
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/registry"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func TestResourceListing(t *testing.T) {
	t.Parallel()
	e := newResourceEnv(t)
	res, err := e.cs.ListResources(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	uris := make([]string, 0, len(res.Resources))
	for _, r := range res.Resources {
		uris = append(uris, r.URI)
	}
	for _, want := range []string{"k8s://kind-test/version", "k8s://kind-test/api", "k8s://kind-test/apis", "k8s://empty/apis"} {
		if !slices.Contains(uris, want) {
			t.Errorf("resources %v lack %s", uris, want)
		}
	}
	tr, err := e.cs.ListResourceTemplates(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	tmpls := make([]string, 0, len(tr.ResourceTemplates))
	for _, rt := range tr.ResourceTemplates {
		tmpls = append(tmpls, rt.URITemplate)
	}
	for _, want := range []string{
		"k8s://{context}/api/v1/namespaces/{namespace}/{resource}/{name}",
		"k8s://{context}/apis/{group}/{version}/namespaces/{namespace}/{resource}/{name}",
		"k8s://{context}/apis/{group}/{version}/{resource}{?labelSelector,fieldSelector,limit,continue,output}",
		"k8s://{context}/api/v1/namespaces/{namespace}/{resource}/{name}/{subresource}{?container,tailLines,sinceSeconds,previous,timestamps}",
	} {
		if !slices.Contains(tmpls, want) {
			t.Errorf("templates lack %s", want)
		}
	}
}

func TestReadResource(t *testing.T) {
	t.Parallel()
	e := newResourceEnv(t)
	const ctx = "k8s://kind-test"
	cases := []struct {
		name, uri string
		want      []string
		not       []string
		wantErr   string
		mime      string
	}{
		{name: "object", uri: ctx + "/api/v1/namespaces/default/pods/web-1", want: []string{"kind: Pod", "name: web-1", "team: a"}, not: []string{"managedFields", "last-applied"}, mime: kube.YAMLMIME},
		{name: "default context", uri: "k8s:///api/v1/namespaces/default/pods/web-1", want: []string{"name: web-1"}},
		{name: "secret redacted", uri: ctx + "/api/v1/namespaces/default/secrets/db", want: []string{"<redacted: 7 bytes>"}, not: []string{"aHVudGVyMg=="}},
		{name: "grouped object", uri: ctx + "/apis/apps/v1/namespaces/default/deployments/web", want: []string{"kind: Deployment", "replicas: 2"}},
		{name: "status", uri: ctx + "/apis/apps/v1/namespaces/default/deployments/web/status", want: []string{"readyReplicas: 1"}},
		{name: "list is wide table", uri: ctx + "/api/v1/namespaces/default/pods", want: []string{"NAME", "READY", "NODE", "web-1", "node-a"}, not: []string{"NAMESPACE", "kind:", "More results"}, mime: "text/plain"},
		{name: "list output table", uri: ctx + "/api/v1/namespaces/default/pods?output=table", want: []string{"READY"}, not: []string{"NODE"}},
		{name: "list output name", uri: ctx + "/api/v1/namespaces/default/pods?output=name", want: []string{"pod/web-1\n"}, not: []string{"READY"}},
		{name: "list output yaml", uri: ctx + "/api/v1/namespaces/default/pods?output=yaml", want: []string{"kind: PodList", "continue: more", "name: web-1"}, not: []string{"managedFields"}, mime: kube.YAMLMIME},
		{name: "list output json", uri: ctx + "/api/v1/namespaces/default/pods?output=json", want: []string{`"kind": "PodList"`}, mime: "application/json"},
		{name: "all-namespaces list", uri: ctx + "/api/v1/pods?labelSelector=app%3Dweb&fieldSelector=status.phase=Running&continue=abc", want: []string{"NAMESPACE", "prod", "api-1", "continue=abc", "fieldSelector=status.phase%3DRunning", "labelSelector=app%3Dweb", "limit=500", "More results: read again with continue=tok%2F1"}},
		{name: "list limit", uri: ctx + "/api/v1/pods?limit=7", want: []string{"limit=7"}},
		{name: "empty list", uri: ctx + "/apis/example.com/v1/namespaces/default/widgets", want: []string{"No resources found in default namespace."}},
		{name: "cluster object", uri: ctx + "/api/v1/namespaces/default", want: []string{"kind: Namespace"}},
		{name: "log default tail", uri: ctx + "/api/v1/namespaces/default/pods/web-1/log", want: []string{"log line", "tailLines=200"}, not: []string{"limitBytes"}, mime: "text/plain"},
		{name: "log params", uri: ctx + "/api/v1/namespaces/default/pods/web-1/log?container=web&tailLines=5&previous=true", want: []string{"container=web", "previous=true", "tailLines=5"}, not: []string{"tailLines=200"}},
		{name: "version", uri: ctx + "/version", want: []string{"gitVersion: v1.37.0"}, mime: kube.YAMLMIME},
		{name: "core versions", uri: ctx + "/api", want: []string{"kind: APIVersions"}},
		{name: "groups", uri: ctx + "/apis", want: []string{"kind: APIGroupList"}},
		{name: "group", uri: ctx + "/apis/apps", want: []string{"groupVersion: apps/v1"}},
		{name: "group version", uri: ctx + "/api/v1", want: []string{"kind: APIResourceList"}},

		{name: "missing object", uri: ctx + "/api/v1/namespaces/default/pods/nope", wantErr: "not found"},
		{name: "unserved group", uri: ctx + "/apis/nope.io", wantErr: "not found"},
		{name: "unserved version", uri: ctx + "/apis/apps/v9/deployments", wantErr: "not found"},
		{name: "unserved resource", uri: ctx + "/api/v1/widgets", wantErr: "not found"},
		{name: "unserved subresource", uri: ctx + "/api/v1/namespaces/default/pods/web-1/scale", wantErr: "not found"},
		{name: "namespace subresource", uri: ctx + "/api/v1/namespaces/default/status", wantErr: "not found"},
		{name: "too deep", uri: ctx + "/api/v1/namespaces/default/pods/web-1/log/x", wantErr: "not found"},
		{name: "unreadable subresource", uri: ctx + "/api/v1/namespaces/default/pods/web-1/exec", wantErr: "can't be read"},
		{name: "namespaced without namespace", uri: ctx + "/api/v1/pods/web-1", wantErr: "are namespaced"},
		{name: "cluster-scoped in namespace", uri: ctx + "/api/v1/namespaces/default/namespaces/x", wantErr: "cluster-scoped"},
		{name: "dot-dot name", uri: ctx + "/api/v1/namespaces/default/pods/..", wantErr: "may not be"},
		{name: "slash in name", uri: ctx + "/api/v1/namespaces/default/pods/a%2Fb", wantErr: "may not contain"},
		{name: "no list verb", uri: ctx + "/api/v1/namespaces/default/bindings", wantErr: "does not support list"},
		{name: "no get verb", uri: ctx + "/api/v1/namespaces/default/bindings/b", wantErr: "does not support get"},
		{name: "bad output", uri: ctx + "/api/v1/pods?output=xml", wantErr: "xml"},
		{name: "table fails", uri: ctx + "/api/v1/namespaces/default/pods?continue=boom", wantErr: "pods"},
		{name: "yaml list fails", uri: ctx + "/api/v1/namespaces/default/events?output=yaml&continue=boom", wantErr: "events"},
		{name: "bad limit", uri: ctx + "/api/v1/pods?limit=-1", wantErr: "positive number"},
		{name: "too large", uri: ctx + "/api/v1/namespaces/kube-system/configmaps?output=yaml", wantErr: "over the 262144-byte limit"},
		{name: "unknown context", uri: "k8s://nope/version", wantErr: "nope"},
		{name: "context status", uri: ctx, want: []string{"context: kind-test", "state: ready", "kinds: "}, mime: kube.YAMLMIME},
		{name: "unknown context status", uri: "k8s://nope", wantErr: "not found"},
		{name: "unconnected context status", uri: "k8s://empty", want: []string{"context: empty", "state: connecting", "kinds: 0"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, mime, err := e.read(t, tc.uri)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want %q (got %q)", err, tc.wantErr, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			kubetest.WantContains(t, got, tc.want...)
			kubetest.WantNotContains(t, got, tc.not...)
			if tc.mime != "" && mime != tc.mime {
				t.Errorf("mime = %q, want %q", mime, tc.mime)
			}
		})
	}
}

func TestParseURI(t *testing.T) {
	t.Parallel()
	ref, err := parseURI("k8s://arn%3Aaws%3Aeks%3Aus-east-1%3A123%3Acluster%2Fprod/api/v1/namespaces/a/pods?limit=5")
	if err != nil {
		t.Fatal(err)
	}
	if ref.context != "arn:aws:eks:us-east-1:123:cluster/prod" || strings.Join(ref.segs, "|") != "api|v1|namespaces|a|pods" || ref.query.Get("limit") != "5" {
		t.Errorf("parseURI = %+v", ref)
	}
	for _, bad := range []string{"https://x/api", "k8s://%zz/api", "k8s://c/api//v1", "k8s://c/a%zz", "k8s://c/api?a=%zz"} {
		if _, err := parseURI(bad); err == nil {
			t.Errorf("parseURI(%q) accepted", bad)
		}
	}
}

func TestContextURI(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]string{
		"kind-dev":                               "k8s://kind-dev",
		"kubernetes-admin@kubernetes":            "k8s://kubernetes-admin%40kubernetes",
		"arn:aws:eks:us-east-1:123:cluster/prod": "k8s://arn%3Aaws%3Aeks%3Aus-east-1%3A123%3Acluster%2Fprod",
		"gke_proj_zone_c~1.x":                    "k8s://gke_proj_zone_c~1.x",
	} {
		got := kube.ContextURI(name)
		if got != want {
			t.Errorf("contextURI(%q) = %q, want %q", name, got, want)
		}
		if ref, err := parseURI(got + "/version"); err != nil || ref.context != name {
			t.Errorf("round trip of %q = %+v, %v", name, ref, err)
		}
	}
}

func TestReadCRD(t *testing.T) {
	t.Parallel()
	e := newResourceEnv(t)
	e.api.Route("GET json /apis/apiextensions.k8s.io/v1/customresourcedefinitions/widgets.example.com",
		`{"kind":"CustomResourceDefinition","apiVersion":"apiextensions.k8s.io/v1","metadata":{"name":"widgets.example.com","managedFields":[{"manager":"x"}]},"spec":{"group":"example.com"}}`)
	got, mime, err := e.read(t, "k8s://kind-test/crds/widget")
	if err != nil {
		t.Fatal(err)
	}
	kubetest.WantContains(t, got, "kind: CustomResourceDefinition", "name: widgets.example.com", "group: example.com")
	kubetest.WantNotContains(t, got, "managedFields")
	if mime != kube.YAMLMIME {
		t.Errorf("mime = %q", mime)
	}
	for uri, want := range map[string]string{
		"k8s://kind-test/crds/pods":   "pod is built into the API server, not defined by a CRD",
		"k8s://kind-test/crds/gizmos": "no such kind",
		"k8s://bare/crds/namespaces":  "not defined by a CRD",
	} {
		if _, _, err := e.read(t, uri); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %q", uri, err, want)
		}
	}
	if got := e.srv.Complete(t.Context(), "k8s://{context}/crds/{kind}", "kind", nil); !slices.Contains(got, "widgets.example.com") || slices.Contains(got, "pods") {
		t.Errorf("kind completions = %v", got)
	}
}

func TestReadNamesFailedGroups(t *testing.T) {
	t.Parallel()
	e := newResourceEnv(t)
	cat, _ := e.srv.Clusters.All()[0].Catalog.(*kubetest.FakeCatalog)
	cat.SetSnapshot(registry.NewSnapshotWithFailures(2,
		map[schema.GroupVersion]error{{Group: "metrics.k8s.io", Version: "v1beta1"}: errors.New("503")}, kubetest.TestKinds()[0]))
	_, _, err := e.read(t, "k8s://kind-test/apis/metrics.k8s.io/v1beta1/pods")
	if err == nil || !strings.Contains(err.Error(), "discovery failed for metrics.k8s.io/v1beta1 (503)") {
		t.Errorf("err = %v", err)
	}
	var je *jsonrpc.Error
	if !errors.As(err, &je) || !strings.HasPrefix(je.Message, "Resource not found") {
		t.Errorf("err = %#v, want a resource-not-found error", err)
	}
}

func TestReadShowsAPIWarnings(t *testing.T) {
	t.Parallel()
	e := newResourceEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/pods/web-1", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Add("Warning", `299 - "deprecated thing"`)
		_, _ = io.WriteString(w, kubetest.Pod)
	})
	got, _, err := e.read(t, "k8s://kind-test/api/v1/namespaces/default/pods/web-1")
	if err != nil || !strings.HasPrefix(got, "# Warning: deprecated thing\n") || !strings.Contains(got, "name: web-1") {
		t.Errorf("read = %q, %v", got, err)
	}
}
