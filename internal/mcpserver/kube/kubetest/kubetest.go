package kubetest

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	"github.com/scrothers/kubemcp/internal/cluster"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/registry"
)

// FixedNow is the clock tests run at.
var FixedNow = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

// FakeCatalog serves a snapshot and publishes the changes tests send.
type FakeCatalog struct {
	mu   sync.Mutex
	snap *registry.Snapshot
	ch   chan registry.Change
}

// NewFakeCatalog returns a catalog of kinds.
func NewFakeCatalog(kinds ...registry.Kind) *FakeCatalog {
	return &FakeCatalog{snap: registry.NewSnapshot(1, kinds...)}
}

// Snapshot returns the current snapshot.
func (f *FakeCatalog) Snapshot() *registry.Snapshot {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snap
}

// SetSnapshot replaces the snapshot without publishing a change.
func (f *FakeCatalog) SetSnapshot(s *registry.Snapshot) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snap = s
}

// Subscribe returns the channel Publish sends on.
func (f *FakeCatalog) Subscribe() (<-chan registry.Change, func()) {
	return f.changes(), func() {}
}

// Publish sends a change to the subscriber.
func (f *FakeCatalog) Publish(ch registry.Change) { f.changes() <- ch }

func (f *FakeCatalog) changes() chan registry.Change {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.ch == nil {
		f.ch = make(chan registry.Change, 1)
	}
	return f.ch
}

// K builds a preferred kind with the common verbs.
func K(group, version, kind, resource string, namespaced bool, opts ...func(*registry.Kind)) registry.Kind {
	kd := registry.Kind{
		GVK:        schema.GroupVersionKind{Group: group, Version: version, Kind: kind},
		Resource:   resource,
		Singular:   strings.ToLower(kind),
		Namespaced: namespaced,
		Verbs:      []string{"create", "delete", "get", "list", "patch", "update", "watch"},
		Preferred:  true,
	}
	for _, o := range opts {
		o(&kd)
	}
	return kd
}

// WithSource sets a kind's source, for K.
func WithSource(s registry.Source) func(*registry.Kind) {
	return func(k *registry.Kind) { k.Source = s }
}

// TestKinds is the catalog of the default test backend.
func TestKinds() []registry.Kind {
	return []registry.Kind{
		K("", "v1", "Pod", "pods", true, func(k *registry.Kind) {
			k.ShortNames = []string{"po"}
			k.Categories = []string{"all"}
			k.Subresources = []string{"ephemeralcontainers", "eviction", "exec", "log", "status"}
		}),
		K("", "v1", "Secret", "secrets", true),
		K("", "v1", "Service", "services", true, func(k *registry.Kind) { k.ShortNames = []string{"svc"} }),
		K("", "v1", "ConfigMap", "configmaps", true, func(k *registry.Kind) { k.ShortNames = []string{"cm"} }),
		K("apiextensions.k8s.io", "v1", "CustomResourceDefinition", "customresourcedefinitions", false, func(k *registry.Kind) { k.ShortNames = []string{"crd"} }),
		K("", "v1", "Event", "events", true, func(k *registry.Kind) { k.ShortNames = []string{"ev"} }),
		K("", "v1", "Namespace", "namespaces", false, func(k *registry.Kind) { k.ShortNames = []string{"ns"} }),
		K("", "v1", "Binding", "bindings", true, func(k *registry.Kind) { k.Verbs = []string{"create"} }),
		K("apps", "v1", "Deployment", "deployments", true, func(k *registry.Kind) {
			k.ShortNames = []string{"deploy"}
			k.Subresources = []string{"scale", "status"}
		}),
		K("apps", "v1", "StatefulSet", "statefulsets", true, func(k *registry.Kind) { k.Subresources = []string{"scale", "status"} }),
		K("apps", "v1", "DaemonSet", "daemonsets", true),
		K("apps", "v1", "ReplicaSet", "replicasets", true, func(k *registry.Kind) { k.ShortNames = []string{"rs"} }),
		K("apps", "v1", "ControllerRevision", "controllerrevisions", true),
		K("", "v1", "Node", "nodes", false, func(k *registry.Kind) { k.ShortNames = []string{"no"} }),
		K("discovery.k8s.io", "v1", "EndpointSlice", "endpointslices", true),
		K("batch", "v1", "Job", "jobs", true),
		K("batch", "v1", "CronJob", "cronjobs", true, func(k *registry.Kind) { k.ShortNames = []string{"cj"} }),
		K("", "v1", "PersistentVolumeClaim", "persistentvolumeclaims", true),
		K("metrics.k8s.io", "v1beta1", "NodeMetrics", "nodes", false, func(k *registry.Kind) {
			k.Source = registry.SourceAggregated
			k.Verbs = []string{"get", "list"}
		}),
		K("metrics.k8s.io", "v1beta1", "PodMetrics", "pods", true, func(k *registry.Kind) {
			k.Source = registry.SourceAggregated
			k.Verbs = []string{"get", "list"}
		}),
		K("example.com", "v1", "Widget", "widgets", true, func(k *registry.Kind) {
			k.Source = registry.SourceCRD
			k.PrinterColumns = []string{"Color"}
			k.SpecFields = []string{"color", "size"}
		}),
		K("example.com", "v1beta1", "Widget", "widgets", true, func(k *registry.Kind) { k.Preferred = false; k.Source = registry.SourceCRD }),
	}
}

// Backends returns the test backends against api: "kind-test", the
// default, serving TestKinds; "empty", whose discovery hasn't succeeded;
// and "bare", which is connected but serves only namespaces.
func Backends(t *testing.T, api *FakeAPI) []*kube.Backend {
	t.Helper()
	c, err := cluster.New("kind-test", &rest.Config{Host: api.URL})
	if err != nil {
		t.Fatalf("cluster.New: %v", err)
	}
	return []*kube.Backend{
		{Name: "kind-test", Namespace: "default", Dynamic: c.Dynamic, REST: c.REST(), Catalog: NewFakeCatalog(TestKinds()...)},
		{Name: "empty", Namespace: "default", Dynamic: c.Dynamic, REST: c.REST(), Catalog: NewFakeCatalog()},
		{Name: "bare", Namespace: "default", Dynamic: c.Dynamic, REST: c.REST(), Catalog: NewFakeCatalog(K("", "v1", "Namespace", "namespaces", false))},
	}
}

// Clusters returns Backends as a kube.Clusters.
func Clusters(t *testing.T, api *FakeAPI) *kube.Clusters {
	t.Helper()
	c, err := kube.NewClusters(Backends(t, api))
	if err != nil {
		t.Fatalf("NewClusters: %v", err)
	}
	return c
}

// Connect connects an in-memory MCP client to srv, closed when the test
// ends. copts may be nil.
func Connect(t *testing.T, srv *mcp.Server, copts *mcp.ClientOptions) *mcp.ClientSession {
	t.Helper()
	ct, st := mcp.NewInMemoryTransports()
	ss, err := srv.Connect(t.Context(), st, nil)
	if err != nil {
		t.Fatalf("server connect: %v", err)
	}
	t.Cleanup(func() { _ = ss.Close() })
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "test"}, copts).Connect(t.Context(), ct, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

// Call invokes a tool and returns its text and whether it was an error.
func Call(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) (string, bool) {
	t.Helper()
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("CallTool(%s): %v", tool, err)
	}
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String(), res.IsError
}

// Tools lists the tools by name.
func Tools(t *testing.T, cs *mcp.ClientSession) map[string]*mcp.Tool {
	t.Helper()
	res, err := cs.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	out := map[string]*mcp.Tool{}
	for _, tool := range res.Tools {
		out[tool.Name] = tool
	}
	return out
}

// WantContains fails the test for each want missing from got.
func WantContains(t *testing.T, got string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(got, w) {
			t.Errorf("output missing %q:\n%s", w, got)
		}
	}
}

// WantNotContains fails the test for each of nots found in got.
func WantNotContains(t *testing.T, got string, nots ...string) {
	t.Helper()
	for _, n := range nots {
		if strings.Contains(got, n) {
			t.Errorf("output has %q:\n%s", n, got)
		}
	}
}

// ToolCase is one tool call and what its output must (not) contain.
type ToolCase struct {
	Name    string
	Args    map[string]any
	WantErr bool
	Want    []string
	NotWant []string
}

// RunToolCases runs each case as a parallel subtest.
func RunToolCases(t *testing.T, cs *mcp.ClientSession, tool string, cases []ToolCase) {
	t.Helper()
	for _, tt := range cases {
		t.Run(tt.Name, func(t *testing.T) {
			t.Parallel()
			got, isErr := Call(t, cs, tool, tt.Args)
			if isErr != tt.WantErr {
				t.Fatalf("IsError = %v, want %v: %s", isErr, tt.WantErr, got)
			}
			WantContains(t, got, tt.Want...)
			WantNotContains(t, got, tt.NotWant...)
		})
	}
}
