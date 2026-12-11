package read

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/registry"
)

// metaTable renders rows (name, uid, owner uid, status) as a server-side
// Table with a Status column, as includeObject=Metadata returns.
func metaTable(rows ...[4]string) string {
	rs := make([]string, 0, len(rows))
	for _, r := range rows {
		owners := ""
		if r[2] != "" {
			owners = fmt.Sprintf(`,"ownerReferences":[{"apiVersion":"v1","kind":"X","name":"x","uid":%q}]`, r[2])
		}
		rs = append(rs, fmt.Sprintf(`{"cells":[%q,%q],"object":{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1","metadata":{"name":%q,"uid":%q%s}}}`,
			r[0], r[3], r[0], r[1], owners))
	}
	return `{"kind":"Table","apiVersion":"meta.k8s.io/v1","columnDefinitions":[{"name":"Name","type":"string"},{"name":"Status","type":"string"}],"rows":[` +
		strings.Join(rs, ",") + `]}`
}

func TestDescribeOwnerTree(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET table /apis/apps/v1/namespaces/default/replicasets", metaTable(
		[4]string{"web-old", "rs-old", "uid-deploy", ""},
		[4]string{"web-new", "rs-new", "uid-deploy", ""},
		[4]string{"other", "rs-other", "uid-elsewhere", ""}))
	e.api.Route("GET table /api/v1/namespaces/default/pods", metaTable(
		[4]string{"web-new-1", "p1", "rs-new", "Running"},
		[4]string{"web-new-2", "p2", "rs-new", "CrashLoopBackOff"},
		[4]string{"loner", "p3", "", "Running"}))
	text, isErr := e.call(t, "describe", map[string]any{"resource": "deploy/web"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "Owns:\n  ReplicaSet/web-new\n    Pod/web-new-1 (Running)\n    Pod/web-new-2 (CrashLoopBackOff)\n  ReplicaSet/web-old\n")
	kubetest.WantNotContains(t, text, "other", "loner", "Owner tree:")
}

func TestDescribeOwnerTreeCRD(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /apis/example.com/v1/namespaces/default/widgets/w1", `{"kind":"Widget","apiVersion":"example.com/v1","metadata":{"name":"w1","namespace":"default","uid":"uid-w1"}}`)
	e.api.Route("GET table /api/v1/namespaces/default/configmaps", metaTable([4]string{"w1-config", "cm1", "uid-w1", ""}))
	e.api.Route("GET table /api/v1/namespaces/default/secrets", metaTable([4]string{"w1-creds", "s1", "uid-w1", ""}))
	e.api.Route("GET table /apis/example.com/v1/namespaces/default/widgets", metaTable([4]string{"w1-child", "w2", "uid-w1", ""}))
	e.api.Route("GET table /apis/apps/v1/namespaces/default/deployments", metaTable([4]string{"w1-app", "d1", "uid-w1", ""}))
	e.api.Route("GET table /apis/apps/v1/namespaces/default/replicasets", metaTable([4]string{"w1-app-abc", "rs1", "d1", ""}))
	e.api.Handle("GET table /api/v1/namespaces/default/services", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "services is forbidden")
	})
	e.api.Handle("GET table /api/v1/namespaces/default/pods", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{"continue":"more"},"columnDefinitions":[{"name":"Name"}],"rows":[{"cells":["x"],"object":"bad"}]}`))
	})
	text, isErr := e.call(t, "describe", map[string]any{"resource": "widget/w1"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "Owns:\n", "  ConfigMap/w1-config\n", "  Deployment/w1-app\n    ReplicaSet/w1-app-abc\n", "  Secret/w1-creds\n", "  Widget/w1-child\n",
		"Owner tree:", "services not scanned", "only the first 500 pods in namespace default were scanned",
		"1 pods rows in namespace default were unreadable and skipped")
}

func TestDescribeOwnerTreeScansOwnGroupOnly(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	cat, _ := e.srv.Clusters.All()[0].Catalog.(*kubetest.FakeCatalog)
	cat.SetSnapshot(registry.NewSnapshot(2, append(kubetest.TestKinds(),
		kubetest.K("other.io", "v1", "Gadget", "gadgets", true, kubetest.WithSource(registry.SourceCRD)))...))
	e.api.Route("GET json /apis/example.com/v1/namespaces/default/widgets/w1", `{"kind":"Widget","apiVersion":"example.com/v1","metadata":{"name":"w1","namespace":"default","uid":"uid-w1"}}`)
	var gadgetListed atomic.Bool
	e.api.Handle("GET table /apis/other.io/v1/namespaces/default/gadgets", func(w http.ResponseWriter, _ *http.Request) {
		gadgetListed.Store(true)
		_, _ = w.Write([]byte(metaTable()))
	})
	text, isErr := e.call(t, "describe", map[string]any{"resource": "widget/w1"})
	if isErr {
		t.Fatal(text)
	}
	if gadgetListed.Load() {
		t.Error("a kind outside the owner's group was scanned")
	}
	kubetest.WantContains(t, text, "1 other custom kinds were not scanned (only kinds in example.com")
}

func TestOwnerTreeSharesOneDeadline(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	b := e.srv.Clusters.All()[0]
	pods, _ := b.Catalog.Snapshot().Preferred("", "Pod")
	tree := newOwnerTree(b, kubetest.FixedNow)
	tree.deadline = time.Now().Add(-time.Second) // the call's budget is already spent
	tree.ensure(context.Background(), "default", []registry.Kind{pods})
	if got := strings.Join(tree.trailer(), ""); !strings.Contains(got, "pods not scanned") {
		t.Errorf("trailer %q: listing ignored the call's deadline", got)
	}
}

func TestDescribeOwnerTreeLimits(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	rows := make([][4]string, 0, treeLines+6)
	for i := range treeLines + 5 {
		rows = append(rows, [4]string{fmt.Sprintf("web-%03d", i), fmt.Sprintf("rs%d", i), "uid-deploy", ""})
	}
	// A cycle: the deployment "owns" a ReplicaSet that owns it back.
	rows = append(rows, [4]string{"loop", "uid-deploy", "rs0", ""})
	e.api.Route("GET table /apis/apps/v1/namespaces/default/replicasets", metaTable(rows...))
	e.api.Route("GET table /api/v1/namespaces/default/pods", metaTable())
	text, isErr := e.call(t, "describe", map[string]any{"resource": "deploy/web"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "ReplicaSet/web-049\n", "  … 5 more\n")
	kubetest.WantNotContains(t, text, "ReplicaSet/web-050", "loop")
}

func TestDescribeNoOwnerTree(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	text, _ := e.call(t, "describe", map[string]any{"resource": "pod/web-1"})
	kubetest.WantNotContains(t, text, "Owns", "Owner tree")
	e.api.Route("GET table /apis/apps/v1/namespaces/default/replicasets", metaTable())
	text, _ = e.call(t, "describe", map[string]any{"resource": "deploy/web"})
	kubetest.WantContains(t, text, "Owns:")
	kubetest.WantContains(t, text, "<none>")
}

func TestOwnerChain(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	b := e.srv.Clusters.All()[0]
	e.api.Route("GET json /apis/apps/v1/namespaces/default/replicasets/web-1", `{"kind":"ReplicaSet","apiVersion":"apps/v1","metadata":{"name":"web-1","namespace":"default","ownerReferences":[{"apiVersion":"apps/v1","kind":"Deployment","name":"web","uid":"d","controller":true}]}}`)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web", `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","namespace":"default"}}`)
	pod := &unstructured.Unstructured{Object: map[string]any{"kind": "Pod", "apiVersion": "v1", "metadata": map[string]any{
		"name": "p", "namespace": "default",
		"ownerReferences": []any{
			map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "name": "cm", "uid": "c"},
			map[string]any{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "web-1", "uid": "r", "controller": true},
		},
	}}}
	chain, notes := ownerChain(context.Background(), b, pod)
	if len(chain) != 2 || chain[0].GetName() != "web-1" || chain[1].GetName() != "web" || len(notes) != 0 {
		t.Fatalf("chain %v notes %v", chain, notes)
	}

	for name, ref := range map[string]map[string]any{
		"unknown kind": {"apiVersion": "example.org/v1", "kind": "Nope", "name": "x", "controller": true},
		"bad version":  {"apiVersion": "a/b/c", "kind": "Nope", "name": "x", "controller": true},
		"missing":      {"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "gone", "controller": true},
	} {
		orphan := &unstructured.Unstructured{Object: map[string]any{"metadata": map[string]any{"namespace": "default", "ownerReferences": []any{ref}}}}
		chain, notes := ownerChain(context.Background(), b, orphan)
		if len(chain) != 0 || len(notes) != 1 {
			t.Errorf("%s: chain %v notes %v", name, chain, notes)
		}
	}
}
