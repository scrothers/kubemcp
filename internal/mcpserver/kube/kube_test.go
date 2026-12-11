package kube_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/glob"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/output"
	"github.com/scrothers/kubemcp/internal/registry"
)

func newClusters(t *testing.T) (*kube.Clusters, *kubetest.FakeAPI) {
	t.Helper()
	api := kubetest.NewFakeAPI(t)
	return kubetest.Clusters(t, api), api
}

func TestNewClusters(t *testing.T) {
	t.Parallel()
	if _, err := kube.NewClusters(nil); !errors.Is(err, kube.ErrNoBackends) {
		t.Errorf("NewClusters(nil) = %v, want ErrNoBackends", err)
	}
	b := &kube.Backend{Name: "a"}
	if _, err := kube.NewClusters([]*kube.Backend{b, b}); err == nil || !strings.Contains(err.Error(), `duplicate backend "a"`) {
		t.Errorf("duplicate names: %v", err)
	}
}

func TestClustersWritable(t *testing.T) {
	t.Parallel()
	c, _ := newClusters(t)
	if c.Partial() || c.Writable("") || len(c.WritePatterns()) != 0 {
		t.Error("writable before SetWritable")
	}
	if err := c.CheckWritable(""); !errors.Is(err, kube.ErrReadOnly) || !strings.Contains(err.Error(), "--allow-write to change it") {
		t.Errorf("CheckWritable with none = %v", err)
	}

	c.SetWritable(glob.Set{glob.MustCompile("kind-*")})
	if !c.Partial() {
		t.Error("Partial() = false with one writable context of three")
	}
	if got := c.ContextList(); got != "kind-test, empty (read-only), bare (read-only) (default kind-test)" {
		t.Errorf("ContextList() = %q", got)
	}
	if !c.Writable("") || !c.Writable("kind-test") || c.Writable("empty") || c.Writable("nope") {
		t.Error("Writable wrong")
	}
	if err := c.CheckWritable(""); err != nil {
		t.Errorf("CheckWritable(default) = %v", err)
	}
	if err := c.CheckWritable("empty"); !errors.Is(err, kube.ErrReadOnly) || !strings.Contains(err.Error(), "matching kind-*") {
		t.Errorf("CheckWritable(empty) = %v", err)
	}
	if err := c.CheckWritable("nope"); err == nil || errors.Is(err, kube.ErrReadOnly) {
		t.Errorf("CheckWritable(nope) = %v", err)
	}

	c.SetWritable(glob.Set{glob.MustCompile("*")})
	if c.Partial() || strings.Contains(c.ContextList(), "read-only") {
		t.Errorf("all writable: Partial %v, %q", c.Partial(), c.ContextList())
	}
}

func TestClustersLookup(t *testing.T) {
	t.Parallel()
	c, _ := newClusters(t)
	if got := c.ContextList(); got != "kind-test, empty, bare (default kind-test)" {
		t.Errorf("ContextList() = %q", got)
	}
	if len(c.All()) != 3 {
		t.Errorf("All() = %d backends", len(c.All()))
	}
	for name, want := range map[string]string{"": "kind-test", "empty": "empty", "bare": "bare"} {
		if b, err := c.Lookup(name); err != nil || b.Name != want {
			t.Errorf("Backend(%q) = %v, %v", name, b, err)
		}
	}
	if _, err := c.Backend(t.Context(), "nope"); err == nil || !strings.Contains(err.Error(), `unknown context "nope"; served: kind-test, empty, bare`) {
		t.Errorf("Backend(nope) = %v", err)
	}

	tests := []struct {
		context, kind, want, wantErr string
	}{
		{kind: "po", want: "pods"},
		{kind: "deploy", context: "kind-test", want: "deployments"},
		{kind: "pods", context: "nope", wantErr: "unknown context"},
		{kind: "pods", context: "empty", wantErr: `context "empty": API discovery has not succeeded yet`},
		{kind: "gizmos", wantErr: `context "kind-test": `},
	}
	for _, tt := range tests {
		_, k, err := c.Resolve(t.Context(), tt.context, tt.kind)
		switch {
		case tt.wantErr != "":
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("Resolve(%q, %q) = %v, want error %q", tt.context, tt.kind, err, tt.wantErr)
			}
		case err != nil || k.Resource != tt.want:
			t.Errorf("Resolve(%q, %q) = %s, %v; want %s", tt.context, tt.kind, k.Resource, err, tt.want)
		}
	}
}

func TestResolveTargets(t *testing.T) {
	t.Parallel()
	c, _ := newClusters(t)
	b, targets, err := c.ResolveTargets(t.Context(), "", "po/a deploy/b po/c")
	if err != nil || b.Name != "kind-test" {
		t.Fatalf("ResolveTargets = %v, %v", b, err)
	}
	var got []string
	for _, tg := range targets {
		for _, q := range tg.Queries(kube.Query{Backend: b, Namespace: "ns"}) {
			got = append(got, q.Path())
		}
	}
	want := []string{"/api/v1/namespaces/ns/pods/a", "/api/v1/namespaces/ns/pods/c", "/apis/apps/v1/namespaces/ns/deployments/b"}
	if !slices.Equal(got, want) {
		t.Errorf("queries = %v, want %v", got, want)
	}
	for _, arg := range []string{"", "po/a", "pods/"} {
		ctx := "nope"
		if arg != "po/a" {
			ctx = ""
		}
		if _, _, err := c.ResolveTargets(t.Context(), ctx, arg); err == nil {
			t.Errorf("ResolveTargets(%q, %q) succeeded", ctx, arg)
		}
	}
	if _, _, err := c.ResolveTargets(t.Context(), "", "gizmos"); err == nil {
		t.Error("unknown kind resolved")
	}
}

func TestNamespaceFor(t *testing.T) {
	t.Parallel()
	b := &kube.Backend{Namespace: "def"}
	pods, nodes := kubetest.K("", "v1", "Pod", "pods", true), kubetest.K("", "v1", "Node", "nodes", false)
	tests := []struct {
		k    registry.Kind
		ns   string
		all  bool
		want string
	}{
		{pods, "", false, "def"},
		{pods, "x", false, "x"},
		{pods, "x", true, ""},
		{nodes, "x", false, ""},
	}
	for _, tt := range tests {
		if got := kube.NamespaceFor(b, tt.k, tt.ns, tt.all); got != tt.want {
			t.Errorf("NamespaceFor(%s, %q, %v) = %q, want %q", tt.k.Resource, tt.ns, tt.all, got, tt.want)
		}
	}
}

func TestTruncate(t *testing.T) {
	t.Parallel()
	if got := kube.Truncate("short"); got != "short" {
		t.Errorf("Truncate(short) = %q", got)
	}
	big := strings.Repeat("é", kube.MaxOutputBytes) // 2 bytes each: the cut lands mid-rune
	out := kube.Truncate(big)
	if !strings.Contains(out, "output truncated") {
		t.Error("no truncation notice")
	}
	if !json.Valid([]byte(`"` + strings.Split(out, "\n")[0] + `"`)) {
		t.Error("truncation split a rune")
	}
}

func TestQueryPath(t *testing.T) {
	t.Parallel()
	tests := []struct {
		q    kube.Query
		want string
	}{
		{kube.Query{Kind: kubetest.K("", "v1", "Pod", "pods", true), Namespace: "a", Name: "b"}, "/api/v1/namespaces/a/pods/b"},
		{kube.Query{Kind: kubetest.K("apps", "v1", "Deployment", "deployments", true)}, "/apis/apps/v1/deployments"},
		{kube.Query{Kind: kubetest.K("", "v1", "Node", "nodes", false), Name: "n"}, "/api/v1/nodes/n"},
	}
	for _, tt := range tests {
		if got := tt.q.Path(); got != tt.want {
			t.Errorf("Path() = %q, want %q", got, tt.want)
		}
	}
}

func TestAge(t *testing.T) {
	t.Parallel()
	if got := kube.Age(time.Time{}, kubetest.FixedNow); got != "<unknown>" {
		t.Errorf("Age(zero) = %q", got)
	}
	if got := kube.Age(kubetest.FixedNow.Add(-90*time.Second), kubetest.FixedNow); got != "90s" {
		t.Errorf("Age(90s) = %q", got)
	}
}

func podQuery(t *testing.T, c *kube.Clusters, name string) kube.Query {
	t.Helper()
	b, k, err := c.Resolve(t.Context(), "", "pods")
	if err != nil {
		t.Fatal(err)
	}
	return kube.Query{Backend: b, Kind: k, Namespace: "default", Name: name}
}

func TestQueryGetList(t *testing.T) {
	t.Parallel()
	c, _ := newClusters(t)
	obj, err := podQuery(t, c, "web-1").Get(t.Context())
	if err != nil || obj.GetName() != "web-1" {
		t.Errorf("Get = %v, %v", obj, err)
	}
	if _, err := podQuery(t, c, "gone").Get(t.Context()); err == nil || err.Error() != `pods "gone" not found in namespace default` {
		t.Errorf("Get(gone) = %v", err)
	}
	list, err := podQuery(t, c, "").List(t.Context())
	if err != nil || len(list.Items) != 1 || list.GetContinue() != "more" {
		t.Errorf("List = %v, %v", list, err)
	}
	q := podQuery(t, c, "")
	q.Continue = "boom"
	if _, err := q.List(t.Context()); err == nil || !strings.HasPrefix(err.Error(), "pods: ") {
		t.Errorf("List(boom) = %v", err)
	}
}

func TestQueryTable(t *testing.T) {
	t.Parallel()
	c, api := newClusters(t)
	var gotQuery string
	api.Handle("GET table /api/v1/namespaces/default/configmaps", func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		_, _ = w.Write([]byte(`{"kind":"Table","apiVersion":"meta.k8s.io/v1","columnDefinitions":[{"name":"Name"}],"rows":[]}`))
	})
	b, cm, _ := c.Resolve(t.Context(), "", "cm")
	q := kube.Query{Backend: b, Kind: cm, Namespace: "default", LabelSelector: "a=b", FieldSelector: "x=y", Limit: 5, Continue: "tok"}
	if _, err := q.Table(t.Context(), kubetest.FixedNow); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"labelSelector=a%3Db", "fieldSelector=x%3Dy", "limit=5", "continue=tok", "includeObject=Metadata"} {
		if !strings.Contains(gotQuery, p) {
			t.Errorf("query %q missing %s", gotQuery, p)
		}
	}

	tbl, err := podQuery(t, c, "").Table(t.Context(), kubetest.FixedNow)
	if err != nil || len(tbl.Rows) != 1 || kube.RowName(tbl.Rows[0]) != "web-1" {
		t.Errorf("pod table = %+v, %v", tbl, err)
	}

	// The metrics API ignores the Table Accept header: a NAME/AGE table is
	// built from the list.
	_, nodes, _ := c.Resolve(t.Context(), "", "nodes.metrics.k8s.io")
	tbl, err = kube.Query{Backend: b, Kind: nodes}.Table(t.Context(), kubetest.FixedNow)
	if err != nil || len(tbl.ColumnDefinitions) != 2 || tbl.ColumnDefinitions[1].Name != "Age" || len(tbl.Rows) == 0 {
		t.Errorf("fallback table = %+v, %v", tbl, err)
	}

	// A single plain object, and undecodable responses.
	api.Route("GET table /api/v1/namespaces/default/configmaps/one", `{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"one"}}`)
	api.Route("GET table /api/v1/namespaces/default/configmaps/bad", `not json`)
	tbl, err = kube.Query{Backend: b, Kind: cm, Namespace: "default", Name: "one"}.Table(t.Context(), kubetest.FixedNow)
	if err != nil || len(tbl.Rows) != 1 || tbl.Rows[0].Cells[1] != "<unknown>" {
		t.Errorf("object table = %+v, %v", tbl, err)
	}
	for _, name := range []string{"bad", "missing"} {
		if _, err := (kube.Query{Backend: b, Kind: cm, Namespace: "default", Name: name}).Table(t.Context(), kubetest.FixedNow); err == nil {
			t.Errorf("Table(%s) succeeded", name)
		}
	}
}

func TestRowNameAndMetaObject(t *testing.T) {
	t.Parallel()
	row := metav1.TableRow{Object: kube.MetaObject("ns", `we"ird`)}
	if got := kube.RowName(row); got != `we"ird` {
		t.Errorf("RowName = %q", got)
	}
	if got := kube.RowName(metav1.TableRow{}); got != "" {
		t.Errorf("RowName(empty) = %q", got)
	}
	if kube.InNamespace("") != "" || kube.InNamespace("x") != " in namespace x" {
		t.Error("InNamespace")
	}
}

func TestRenderSection(t *testing.T) {
	t.Parallel()
	pods := kubetest.K("", "v1", "Pod", "pods", true)
	table := func() *metav1.Table {
		return &metav1.Table{
			ColumnDefinitions: []metav1.TableColumnDefinition{{Name: "Name"}, {Name: "Node", Priority: 1}},
			Rows:              []metav1.TableRow{{Cells: []any{"web-1", "node-a"}, Object: kube.MetaObject("default", "web-1")}},
		}
	}
	tests := []struct {
		format     output.Format
		prefix, ns bool
		want, not  string
	}{
		{format: output.FormatName, want: "pod/web-1\n"},
		{format: output.FormatTable, want: "NAME", not: "node-a"},
		{format: output.FormatWide, want: "node-a"},
		{format: output.FormatTable, prefix: true, want: "pod/web-1"},
		{format: output.FormatTable, ns: true, want: "NAMESPACE"},
	}
	for _, tt := range tests {
		got := kube.RenderSection(pods, table(), tt.format, tt.prefix, tt.ns)
		kubetest.WantContains(t, got, tt.want)
		if tt.not != "" {
			kubetest.WantNotContains(t, got, tt.not)
		}
	}
	if kube.ScopeSuffix("x", false) != " in x namespace" || kube.ScopeSuffix("x", true) != "" || kube.ScopeSuffix("", false) != "" {
		t.Error("ScopeSuffix")
	}
}

func TestURIs(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]string{
		"kind-dev":                               "k8s://kind-dev",
		"kubernetes-admin@kubernetes":            "k8s://kubernetes-admin%40kubernetes",
		"arn:aws:eks:us-east-1:123:cluster/prod": "k8s://arn%3Aaws%3Aeks%3Aus-east-1%3A123%3Acluster%2Fprod",
		"gke_proj_zone_c~1.x":                    "k8s://gke_proj_zone_c~1.x",
	} {
		if got := kube.ContextURI(name); got != want {
			t.Errorf("ContextURI(%q) = %q, want %q", name, got, want)
		}
	}
	b := &kube.Backend{Name: "a b"}
	got := kube.ObjectURI(b, kubetest.K("apps", "v1", "Deployment", "deployments", true), "ns", "web")
	if got != "k8s://a%20b/apis/apps/v1/namespaces/ns/deployments/web" {
		t.Errorf("ObjectURI = %q", got)
	}
}

func TestPodHelpers(t *testing.T) {
	t.Parallel()
	c, _ := newClusters(t)
	b, _ := c.Backend(t.Context(), "")
	if k, err := kube.ServedPods(b); err != nil || k.Resource != "pods" {
		t.Errorf("ServedPods = %v, %v", k, err)
	}
	empty, _ := c.Lookup("empty")
	if _, err := kube.ServedPods(empty); err == nil {
		t.Error("ServedPods on an empty catalog succeeded")
	}

	var pod unstructured.Unstructured
	if err := pod.UnmarshalJSON([]byte(kubetest.MultiPod)); err != nil {
		t.Fatal(err)
	}
	if got := kube.ContainerNames(&pod); fmt.Sprint(got) != "[init app sidecar]" {
		t.Errorf("ContainerNames = %v", got)
	}

	for spec, want := range map[string]string{
		`{"selector":{"matchLabels":{"app":"web"}}}`: "app=web",
		`{"selector":{"app":"db"}}`:                  "app=db",
		`{}`:                                         "",
	} {
		var obj unstructured.Unstructured
		if err := obj.UnmarshalJSON([]byte(`{"kind":"X","apiVersion":"v1","spec":` + spec + `}`)); err != nil {
			t.Fatal(err)
		}
		got, err := kube.WorkloadSelector(&obj)
		if got != want || (want == "") != (err != nil) {
			t.Errorf("WorkloadSelector(%s) = %q, %v", spec, got, err)
		}
	}

	if got := kube.ListNames(t.Context(), b, kube.PodsGVR, "default"); fmt.Sprint(got) != "[web-1]" {
		t.Errorf("ListNames = %v", got)
	}
	if got := kube.ListNames(t.Context(), b, kube.PodsGVR, "nowhere"); got != nil {
		t.Errorf("ListNames(nowhere) = %v", got)
	}
}

func TestPodFor(t *testing.T) {
	t.Parallel()
	c, api := newClusters(t)
	b, _ := c.Backend(t.Context(), "")
	podKind, _ := kube.ServedPods(b)
	podList := func(names ...string) string {
		items := make([]string, 0, len(names))
		for _, n := range names {
			items = append(items, strings.Replace(kubetest.Pod, `"web-1"`, `"`+n+`"`, 1))
		}
		return `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[` + strings.Join(items, ",") + `]}`
	}
	api.Route("GET json /apis/apps/v1/namespaces/default/statefulsets/db", `{"kind":"StatefulSet","apiVersion":"apps/v1","metadata":{"name":"db"},"spec":{}}`)
	api.Route("GET json /apis/apps/v1/namespaces/other/deployments/web", kubetest.Deployment)
	api.Route("GET json /api/v1/namespaces/other/pods", podList("web-b", "web-a"))
	api.Route("GET json /apis/apps/v1/namespaces/empty/deployments/web", kubetest.Deployment)
	api.Route("GET json /api/v1/namespaces/empty/pods", podList())

	tests := []struct {
		ns, resource, wantPod, wantNote, wantErr string
	}{
		{ns: "default", resource: "web-1", wantPod: "web-1"},
		{ns: "default", resource: "pod/web-1", wantPod: "web-1"},
		{ns: "default", resource: "deploy/web", wantPod: "web-1"},
		{ns: "other", resource: "deploy/web", wantPod: "web-a", wantNote: "Found 2 pods, using pod/web-a"},
		{ns: "empty", resource: "deploy/web", wantErr: "deployment.apps/web has no pods"},
		{ns: "default", resource: "statefulset/db", wantErr: "statefulset.apps/db: has no pod selector"},
		{ns: "default", resource: "deploy/gone", wantErr: "not found"},
		{ns: "default", resource: "gizmo/x", wantErr: "gizmo"},
	}
	for _, tt := range tests {
		pod, note, err := c.PodFor(t.Context(), b, podKind, tt.ns, tt.resource)
		switch {
		case tt.wantErr != "":
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("PodFor(%s, %s) = %v, want error %q", tt.ns, tt.resource, err, tt.wantErr)
			}
		case err != nil || pod.GetName() != tt.wantPod || !strings.Contains(note, tt.wantNote):
			t.Errorf("PodFor(%s, %s) = %v, %q, %v; want %s", tt.ns, tt.resource, pod, note, err, tt.wantPod)
		}
	}
	if _, err := kube.ListPods(t.Context(), b, podKind, "default", "boom"); err != nil {
		t.Errorf("ListPods: %v", err)
	}
	q := kube.Query{Backend: b, Kind: podKind, Namespace: "default", Continue: "boom"}
	if _, err := q.List(t.Context()); err == nil {
		t.Error("List(boom) succeeded")
	}
}

func TestLogStreams(t *testing.T) {
	t.Parallel()
	parse := func(raw string) unstructured.Unstructured {
		var u unstructured.Unstructured
		if err := u.UnmarshalJSON([]byte(raw)); err != nil {
			t.Fatal(err)
		}
		return u
	}
	single, multi := parse(kubetest.Pod), parse(kubetest.MultiPod)
	annotated := parse(kubetest.MultiPod)
	annotated.SetAnnotations(map[string]string{"kubectl.kubernetes.io/default-container": "sidecar"})
	tests := []struct {
		name      string
		pods      []unstructured.Unstructured
		container string
		all       bool
		want      string
		wantErr   string
	}{
		{name: "only container", pods: []unstructured.Unstructured{single}, want: "[{web-1 web}]"},
		{name: "explicit", pods: []unstructured.Unstructured{multi}, container: "app", want: "[{multi app}]"},
		{name: "missing", pods: []unstructured.Unstructured{multi}, container: "nope", wantErr: `container "nope" not found in pod multi`},
		{name: "all", pods: []unstructured.Unstructured{multi}, all: true, want: "[{multi init} {multi app} {multi sidecar}]"},
		{name: "annotation", pods: []unstructured.Unstructured{annotated}, want: "[{multi sidecar}]"},
		{name: "ambiguous", pods: []unstructured.Unstructured{multi}, wantErr: "has several containers"},
	}
	for _, tt := range tests {
		got, err := kube.LogStreams(tt.pods, tt.container, tt.all)
		switch {
		case tt.wantErr != "":
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("%s: err = %v, want %q", tt.name, err, tt.wantErr)
			}
		case err != nil || fmt.Sprint(got) != tt.want:
			t.Errorf("%s: LogStreams = %v, %v; want %s", tt.name, got, err, tt.want)
		}
	}
}

func TestNamedTargets(t *testing.T) {
	t.Parallel()
	c, _ := newClusters(t)
	if _, targets, err := c.NamedTargets(t.Context(), "", "deploy/web", "scale"); err != nil || len(targets) != 1 || targets[0].Names[0] != "web" {
		t.Errorf("NamedTargets(deploy/web) = %v, %v", targets, err)
	}
	if _, _, err := c.NamedTargets(t.Context(), "", "deploy", "scale"); !errors.Is(err, kube.ErrArgs) || !strings.Contains(err.Error(), "scale needs object names") {
		t.Errorf("NamedTargets(deploy) = %v", err)
	}
	if _, _, err := c.NamedTargets(t.Context(), "nope", "deploy/web", "scale"); err == nil {
		t.Error("unknown context accepted")
	}
}

func TestSelect(t *testing.T) {
	t.Parallel()
	c, api := newClusters(t)
	api.Route("GET json /api/v1/pods", kubetest.PodList)
	resolve := func(arg string) (*kube.Backend, []kube.Target) {
		t.Helper()
		b, targets, err := c.ResolveTargets(t.Context(), "", arg)
		if err != nil {
			t.Fatal(err)
		}
		return b, targets
	}
	paths := func(qs []kube.Query) string {
		out := make([]string, 0, len(qs))
		for _, q := range qs {
			out = append(out, q.Path())
		}
		return strings.Join(out, " ")
	}
	tests := []struct {
		name, arg string
		sel       kube.Selection
		want      string
		wantErr   string
	}{
		{name: "named", arg: "pod/a pod/b", sel: kube.Selection{Verb: "get"}, want: "/api/v1/namespaces/default/pods/a /api/v1/namespaces/default/pods/b"},
		{name: "selector lists", arg: "pods", sel: kube.Selection{Verb: "delete", Selector: "app=web"}, want: "/api/v1/namespaces/default/pods/web-1"},
		{name: "all namespaces", arg: "pods", sel: kube.Selection{Verb: "get", All: true, AllNamespaces: true}, want: "/api/v1/namespaces/default/pods/web-1"},
		{name: "names and selector", arg: "pod/a", sel: kube.Selection{Verb: "get", Selector: "x=y"}, wantErr: "names cannot be combined"},
		{name: "nothing chosen", arg: "pods", sel: kube.Selection{Verb: "delete"}, wantErr: "name the pods to delete, or pass selector or all"},
		{name: "verb unsupported", arg: "bindings", sel: kube.Selection{Verb: "delete", All: true}, wantErr: "bindings does not support delete"},
	}
	for _, tt := range tests {
		b, targets := resolve(tt.arg)
		qs, err := kube.Select(t.Context(), b, targets, tt.sel)
		switch {
		case tt.wantErr != "":
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("%s: err = %v, want %q", tt.name, err, tt.wantErr)
			}
		case err != nil || paths(qs) != tt.want:
			t.Errorf("%s: Select = %s, %v; want %s", tt.name, paths(qs), err, tt.want)
		}
	}
}

func TestQueryRejectsPathTraversal(t *testing.T) {
	t.Parallel()
	c, _ := newClusters(t)
	b, k, err := c.Resolve(t.Context(), "", "configmaps")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, ns, obj string
		bad           bool
	}{
		{name: "namespace climbs out", ns: "x/../../../api/v1/secrets", bad: true},
		{name: "name climbs out", ns: "default", obj: "../secrets/s", bad: true},
		{name: "dot dot name", ns: "default", obj: "..", bad: true},
		{name: "percent", ns: "default", obj: "a%2fb", bad: true},
		{name: "colon", ns: "default", obj: "system:foo"},
		{name: "at and dots", ns: "default", obj: "a@b.c"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			q := kube.Query{Backend: b, Kind: k, Namespace: tt.ns, Name: tt.obj}
			_, terr := q.Table(t.Context(), kubetest.FixedNow)
			_, gerr := q.Get(t.Context())
			q.Name = ""
			_, lerr := q.List(t.Context())
			for _, err := range []error{terr, gerr} {
				if got := errors.Is(err, kube.ErrArgs); got != tt.bad {
					t.Errorf("errors.Is(%v, ErrArgs) = %v, want %v", err, got, tt.bad)
				}
			}
			if got := errors.Is(lerr, kube.ErrArgs); got != (tt.bad && tt.obj == "") {
				t.Errorf("List err = %v", lerr)
			}
		})
	}
}

func TestExpiredContinueToken(t *testing.T) {
	t.Parallel()
	c, api := newClusters(t)
	api.Handle("GET json /api/v1/namespaces/default/configmaps", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusGone, "Expired", "too old resource version")
	})
	b, k, _ := c.Resolve(t.Context(), "", "configmaps")
	_, err := kube.Query{Backend: b, Kind: k, Namespace: "default", Continue: "old"}.List(t.Context())
	if err == nil || !strings.Contains(err.Error(), "continue token expired; repeat the call without continue") {
		t.Errorf("err = %v", err)
	}
}

func TestPodForPrefersReadyActivePods(t *testing.T) {
	t.Parallel()
	c, api := newClusters(t)
	b, _ := c.Backend(t.Context(), "")
	podKind, _ := kube.ServedPods(b)
	pod := func(name, phase, ready, extra string) string {
		return `{"metadata":{"name":"` + name + `"` + extra + `},"status":{"phase":"` + phase + `","conditions":[{"type":"Ready","status":"` + ready + `"}]}}`
	}
	api.Route("GET json /apis/apps/v1/namespaces/mixed/deployments/web", kubetest.Deployment)
	api.Route("GET json /api/v1/namespaces/mixed/pods", `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[`+
		pod("a-failed", "Failed", "False", "")+","+
		pod("b-terminating", "Running", "True", `,"deletionTimestamp":"2026-12-10T11:00:00Z"`)+","+
		pod("c-notready", "Running", "False", "")+","+
		pod("d-ready", "Running", "True", "")+","+
		pod("e-ready", "Running", "True", "")+`]}`)
	got, note, err := c.PodFor(t.Context(), b, podKind, "mixed", "deploy/web")
	if err != nil || got.GetName() != "d-ready" || !strings.Contains(note, "Found 5 pods, using pod/d-ready") {
		t.Errorf("PodFor = %v, %q, %v; want d-ready", got, note, err)
	}
}
