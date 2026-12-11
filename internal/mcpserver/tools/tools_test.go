package tools_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/registry"
)

func newBase(t *testing.T) (*tools.Base, *kubetest.FakeAPI) {
	t.Helper()
	api := kubetest.NewFakeAPI(t)
	b := tools.NewBase(kubetest.Clusters(t, api))
	return &b, api
}

func TestNewBase(t *testing.T) {
	t.Parallel()
	b, _ := newBase(t)
	if b.Poll != tools.DefaultPoll || b.Now == nil || b.Clusters == nil {
		t.Errorf("NewBase = %+v", b)
	}
}

func TestTextTruncates(t *testing.T) {
	t.Parallel()
	big := strings.Repeat("é", kube.MaxOutputBytes) // 2 bytes each: the cut lands mid-rune
	out := tools.Text(big).Content[0].(*mcp.TextContent).Text
	if !strings.Contains(out, "output truncated") {
		t.Error("no truncation notice")
	}
	if !json.Valid([]byte(`"` + strings.Split(out, "\n")[0] + `"`)) {
		t.Error("truncation split a rune")
	}
}

type slowIn struct {
	Wait string `json:"wait,omitempty"`
}

// TestAddAndProgress registers a tool that reports progress and checks
// its name, title, annotations and notifications.
func TestAddAndProgress(t *testing.T) {
	t.Parallel()
	srv := mcp.NewServer(&mcp.Implementation{Name: "t", Version: "0"}, nil)
	tools.Add(srv, "k8s_", "wait", "waits", tools.ReadOnly(), func(ctx context.Context, req *mcp.CallToolRequest, in slowIn) (*mcp.CallToolResult, any, error) {
		d, _ := time.ParseDuration(in.Wait)
		prog := tools.NewProgress(req, time.Second)
		prog.Report(ctx, "starting")
		stop := prog.Heartbeat(ctx, 5*time.Millisecond, func() string { return fmt.Sprint("waited ", prog.Elapsed() > 0) })
		time.Sleep(d)
		stop()
		return tools.Text("done"), nil, nil
	})
	log := &kubetest.ProgressLog{}
	cs := kubetest.Connect(t, srv, &mcp.ClientOptions{ProgressNotificationHandler: log.Handle})

	tool := kubetest.Tools(t, cs)["k8s_wait"]
	if tool == nil || tool.Title != "Wait for a condition" || !tool.Annotations.ReadOnlyHint || !tool.Annotations.IdempotentHint {
		t.Fatalf("tool = %+v", tool)
	}
	if got := kubetest.CallWithProgress(t, cs, "k8s_wait", map[string]any{"wait": "30ms"}); got != "done" {
		t.Errorf("result = %q", got)
	}
	kubetest.WantContains(t, log.Messages(), "starting", "waited true")
	if bad := log.Bad(); bad != "" {
		t.Error(bad)
	}

	// Without a token nothing is sent, and a nil request is fine.
	before := log.Messages()
	if got, _ := kubetest.Call(t, cs, "k8s_wait", map[string]any{"wait": "10ms"}); got != "done" {
		t.Errorf("result = %q", got)
	}
	if log.Messages() != before {
		t.Error("progress sent without a token")
	}
	p := tools.NewProgress(nil, 0)
	p.Report(t.Context(), "ignored")
	p.Heartbeat(t.Context(), time.Millisecond, func() string { return "" })()
	var nilProgress *tools.Progress
	nilProgress.Report(t.Context(), "ignored")
	if *tools.Ptr(3) != 3 {
		t.Error("Ptr")
	}
}

func TestLinks(t *testing.T) {
	t.Parallel()
	b, _ := newBase(t)
	be, pods, err := b.Clusters.Resolve(t.Context(), "", "pods")
	if err != nil {
		t.Fatal(err)
	}
	_, deploy, _ := b.Clusters.Resolve(t.Context(), "", "deploy")
	links := tools.QueryLinks([]kube.Query{
		{Backend: be, Kind: pods, Namespace: "default", Name: "web-1"},
		{Backend: be, Kind: pods, Namespace: "default", LabelSelector: "app in (a,b)", FieldSelector: "x=y"},
		{Backend: be, Kind: deploy},
	})
	got := make([]string, 0, len(links))
	for _, l := range links {
		rl, _ := l.(*mcp.ResourceLink)
		got = append(got, rl.Name+" "+rl.URI+" "+rl.MIMEType)
	}
	want := []string{
		"pod/web-1 k8s://kind-test/api/v1/namespaces/default/pods/web-1 application/yaml",
		"pods in default k8s://kind-test/api/v1/namespaces/default/pods?fieldSelector=x%3Dy&labelSelector=app%20in%20%28a%2Cb%29 text/plain",
		"deployments k8s://kind-test/apis/apps/v1/deployments text/plain",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("links:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	many := make([]kube.Query, 0, tools.MaxLinks+5)
	for i := range tools.MaxLinks + 5 {
		many = append(many, kube.Query{Backend: be, Kind: pods, Namespace: "default", Name: fmt.Sprint("p", i)})
	}
	if n := len(tools.QueryLinks(many)); n != tools.MaxLinks {
		t.Errorf("%d links, want %d", n, tools.MaxLinks)
	}

	obj := &unstructured.Unstructured{}
	obj.SetNamespace("default")
	obj.SetName("web")
	res := tools.WithLinks(tools.Text("x"), tools.ObjectLinks(be, []registry.Kind{deploy}, []*unstructured.Unstructured{obj}))
	if len(res.Content) != 2 || res.Content[1].(*mcp.ResourceLink).URI != "k8s://kind-test/apis/apps/v1/namespaces/default/deployments/web" {
		t.Errorf("WithLinks = %+v", res.Content)
	}
	failed := tools.Text("boom")
	failed.IsError = true
	if res := tools.WithLinks(failed, tools.ObjectLinks(be, []registry.Kind{deploy}, []*unstructured.Unstructured{obj})); len(res.Content) != 1 {
		t.Error("links added to an error result")
	}
}

func TestManifestItems(t *testing.T) {
	t.Parallel()
	b, _ := newBase(t)
	in := tools.ManifestInput{Namespace: "team", Manifest: `
apiVersion: v1
kind: ConfigMap
metadata: {name: cm}
---
apiVersion: example.com/v1
kind: Gizmo
metadata: {name: g}
---
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: gizmos.example.com}
---
apiVersion: v1
kind: Namespace
metadata: {name: team}
---
apiVersion: v1
kind: Secret
metadata: {name: s, namespace: other}
---
apiVersion: v1
kind: Binding
metadata: {name: bind}
`}
	be, items, err := b.ManifestItems(t.Context(), in, "patch")
	if err != nil || be.Name != "kind-test" {
		t.Fatalf("ManifestItems = %v, %v", be, err)
	}
	got := make([]string, 0, len(items))
	for _, it := range items {
		line := it.Ref() + " ns=" + it.Obj.GetNamespace()
		if it.Err != nil {
			line += " err=" + it.Err.Error()
		}
		got = append(got, line)
	}
	want := []string{
		"namespace/team ns=",
		"customresourcedefinition.apiextensions.k8s.io/gizmos.example.com ns=",
		"configmap/cm ns=team",
		`gizmo/g ns= err=no matches for kind "Gizmo" in version "example.com/v1"; a CRD in this manifest may not be served yet: retry in a few seconds`,
		`secret/s ns=other err=the namespace from the provided object "other" does not match the namespace "team"`,
		"binding/bind ns= err=bindings does not support patch",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("items:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}

	for _, bad := range []tools.ManifestInput{
		{Context: "nope", Manifest: "kind: ConfigMap"},
		{Manifest: "{"},
		{Context: "empty", Manifest: "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: x}\n"},
	} {
		if _, _, err := b.ManifestItems(t.Context(), bad, "patch"); err == nil {
			t.Errorf("ManifestItems(%+v) succeeded", bad)
		}
	}
}

func TestLiveObjectAndServerApply(t *testing.T) {
	t.Parallel()
	b, api := newBase(t)
	in := tools.ManifestInput{Manifest: "apiVersion: v1\nkind: Pod\nmetadata: {name: web-1}\n---\napiVersion: v1\nkind: Pod\nmetadata: {name: new}\n---\napiVersion: v1\nkind: Pod\nmetadata: {name: broken}\n"}
	be, items, err := b.ManifestItems(t.Context(), in, "patch")
	if err != nil {
		t.Fatal(err)
	}
	if live, found, err := tools.LiveObject(t.Context(), be, items[0]); err != nil || !found || live.GetName() != "web-1" {
		t.Errorf("LiveObject(web-1) = %v, %v, %v", live, found, err)
	}
	if _, found, err := tools.LiveObject(t.Context(), be, items[1]); err != nil || found {
		t.Errorf("LiveObject(new) = %v, %v", found, err)
	}
	api.Handle("GET json /api/v1/namespaces/default/pods/broken", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "no")
	})
	if _, _, err := tools.LiveObject(t.Context(), be, items[2]); err == nil {
		t.Error("LiveObject(broken) succeeded")
	}

	var applied kubetest.RecordedRequest
	api.Handle("PATCH json /api/v1/namespaces/default/pods/web-1", func(w http.ResponseWriter, r *http.Request) {
		applied = kubetest.RecordedRequest{Query: r.URL.RawQuery, ContentType: r.Header.Get("Content-Type")}
		_, _ = w.Write([]byte(kubetest.Pod))
	})
	if got, err := tools.ServerApply(t.Context(), be, items[0], true, true); err != nil || got.GetName() != "web-1" {
		t.Errorf("ServerApply = %v, %v", got, err)
	}
	kubetest.WantContains(t, applied.Query, "fieldManager=kubemcp", "force=true", "dryRun=All")
	kubetest.WantContains(t, applied.ContentType, "apply-patch")

	api.Handle("PATCH json /api/v1/namespaces/default/pods/new", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusConflict, "Conflict", "Apply failed with 1 conflict")
	})
	if _, err := tools.ServerApply(t.Context(), be, items[1], false, false); err == nil || !strings.Contains(err.Error(), "set forceConflicts") {
		t.Errorf("ServerApply conflict = %v", err)
	}
	if _, err := tools.ServerApply(t.Context(), be, items[2], false, false); err == nil {
		t.Error("ServerApply(broken) succeeded")
	}

	var u unstructured.Unstructured
	if err := u.UnmarshalJSON([]byte(kubetest.Pod)); err != nil {
		t.Fatal(err)
	}
	n := tools.Normalized(&u)
	meta, _ := n["metadata"].(map[string]any)
	if _, ok := meta["managedFields"]; ok {
		t.Error("Normalized kept managedFields")
	}
	unknown := tools.ManifestItem{Obj: &u, Err: fmt.Errorf("x")}
	if unknown.Ref() != "pod/web-1" {
		t.Errorf("Ref of an unresolved item = %q", unknown.Ref())
	}
}

func TestManifestItemsNameFailedGroups(t *testing.T) {
	t.Parallel()
	b, _ := newBase(t)
	cat, _ := b.Clusters.All()[0].Catalog.(*kubetest.FakeCatalog)
	cat.SetSnapshot(registry.NewSnapshotWithFailures(2,
		map[schema.GroupVersion]error{{Group: "example.com", Version: "v1"}: errors.New("503")}, kubetest.TestKinds()[0]))
	in := tools.ManifestInput{Manifest: "apiVersion: example.com/v1\nkind: Gizmo\nmetadata: {name: g}\n"}
	_, items, err := b.ManifestItems(t.Context(), in, "create")
	if err != nil || len(items) != 1 || items[0].Err == nil || !strings.Contains(items[0].Err.Error(), "discovery failed for example.com/v1 (503)") {
		t.Errorf("items = %+v, %v", items, err)
	}
}

func TestWarningsSurviveEmptyResult(t *testing.T) {
	t.Parallel()
	b, api := newBase(t)
	api.Handle("GET json /api/v1/namespaces/default/pods/warn", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Warning", `299 - "v1 is deprecated"`)
		_, _ = w.Write([]byte(kubetest.Pod))
	})
	srv := mcp.NewServer(&mcp.Implementation{Name: "t", Version: "0"}, nil)
	tools.Add(srv, "k8s_", "warn", "warns", tools.ReadOnly(), func(ctx context.Context, _ *mcp.CallToolRequest, _ slowIn) (*mcp.CallToolResult, any, error) {
		be, k, err := b.Clusters.Resolve(ctx, "", "pods")
		if err != nil {
			return nil, nil, err
		}
		_, err = kube.Query{Backend: be, Kind: k, Namespace: "default", Name: "warn"}.Get(ctx)
		return nil, nil, err
	})
	cs := kubetest.Connect(t, srv, nil)
	got, _ := kubetest.Call(t, cs, "k8s_warn", nil)
	if !strings.Contains(got, "Warning: v1 is deprecated") {
		t.Errorf("result = %q", got)
	}
}
