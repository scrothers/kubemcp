package registry

import (
	"errors"
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var testTime = time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)

func group(name string, versions ...string) *metav1.APIGroup {
	g := &metav1.APIGroup{Name: name, PreferredVersion: metav1.GroupVersionForDiscovery{Version: versions[0]}}
	for _, v := range versions {
		g.Versions = append(g.Versions, metav1.GroupVersionForDiscovery{Version: v})
	}
	return g
}

func list(gv string, resources ...metav1.APIResource) *metav1.APIResourceList {
	return &metav1.APIResourceList{GroupVersion: gv, APIResources: resources}
}

func res(name, kind string, namespaced bool, verbs ...string) metav1.APIResource {
	return metav1.APIResource{Name: name, Kind: kind, Namespaced: namespaced, Verbs: verbs}
}

func baseDiscovery() discovered {
	pods := res("pods", "Pod", true, "list", "get", "watch")
	pods.ShortNames = []string{"po"}
	pods.Categories = []string{"all"}
	certs := res("certificates", "Certificate", true, "list", "get")
	certs.SingularName = "certificate"
	return discovered{
		groups: []*metav1.APIGroup{group("", "v1"), group("cert-manager.io", "v1", "v1alpha1"), group("metrics.k8s.io", "v1beta1")},
		lists: []*metav1.APIResourceList{
			list("v1", pods, res("pods/log", "Pod", true, "get"), res("pods/status", "Pod", true, "get"), res("namespaces", "Namespace", false, "list")),
			list("cert-manager.io/v1", certs),
			list("cert-manager.io/v1alpha1", certs),
			list("metrics.k8s.io/v1beta1", res("nodes", "NodeMetrics", false, "list")),
		},
	}
}

func baseHints() hints {
	return hints{
		crds: map[schema.GroupResource]CRDInfo{
			{Group: "cert-manager.io", Resource: "certificates"}: {
				PrinterColumns: map[string][]string{"v1": {"Ready", "Secret"}},
				SpecFields:     map[string][]string{"v1": {"issuerRef", "secretName"}},
			},
		},
		aggregated: map[schema.GroupVersion]bool{{Group: "metrics.k8s.io", Version: "v1beta1"}: true},
	}
}

func TestBuild(t *testing.T) {
	t.Parallel()
	s := build(baseDiscovery(), nil, baseHints(), 1, testTime)

	if s.Len() != 5 {
		t.Fatalf("Len() = %d, want 5 (subresources must not be kinds): %v", s.Len(), s.Kinds())
	}

	pods, ok := s.Lookup(schema.GroupVersionResource{Version: "v1", Resource: "pods"})
	if !ok {
		t.Fatal("pods not found")
	}
	if !slices.Equal(pods.Subresources, []string{"log", "status"}) {
		t.Errorf("pods.Subresources = %v, want [log status]", pods.Subresources)
	}
	if pods.Singular != "pod" {
		t.Errorf("pods.Singular = %q, want pod (derived from kind)", pods.Singular)
	}
	if !pods.Preferred || pods.Source != SourceBuiltin {
		t.Errorf("pods Preferred/Source = %v/%v, want true/builtin", pods.Preferred, pods.Source)
	}
	if !slices.Equal(pods.Verbs, []string{"get", "list", "watch"}) {
		t.Errorf("pods.Verbs = %v, want sorted", pods.Verbs)
	}

	cert, ok := s.Preferred("cert-manager.io", "Certificate")
	if !ok {
		t.Fatal("preferred Certificate not found")
	}
	if cert.GVK.Version != "v1" || cert.Source != SourceCRD {
		t.Errorf("Certificate version/source = %s/%v, want v1/crd", cert.GVK.Version, cert.Source)
	}
	if !slices.Equal(cert.PrinterColumns, []string{"Ready", "Secret"}) || !slices.Equal(cert.SpecFields, []string{"issuerRef", "secretName"}) {
		t.Errorf("Certificate enrichment = %v / %v", cert.PrinterColumns, cert.SpecFields)
	}

	alpha, _ := s.Lookup(schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1alpha1", Resource: "certificates"})
	if alpha.Preferred || alpha.PrinterColumns != nil {
		t.Errorf("v1alpha1 Preferred/PrinterColumns = %v/%v, want false/nil", alpha.Preferred, alpha.PrinterColumns)
	}

	metrics, _ := s.Lookup(schema.GroupVersionResource{Group: "metrics.k8s.io", Version: "v1beta1", Resource: "nodes"})
	if metrics.Source != SourceAggregated {
		t.Errorf("NodeMetrics source = %v, want aggregated", metrics.Source)
	}

	if _, ok := s.Lookup(schema.GroupVersionResource{Resource: "nope"}); ok {
		t.Error("Lookup(nope) found something")
	}
	if _, ok := s.Preferred("", "Nope"); ok {
		t.Error("Preferred(Nope) found something")
	}
}

func TestForGVK(t *testing.T) {
	t.Parallel()
	s := build(baseDiscovery(), nil, baseHints(), 1, testTime)
	if got, ok := s.ForGVK(schema.GroupVersionKind{Group: "cert-manager.io", Version: "v1alpha1", Kind: "Certificate"}); !ok || got.Preferred {
		t.Errorf("ForGVK(v1alpha1 Certificate) = %v, %v", got.Key(), ok)
	}
	if _, ok := s.ForGVK(schema.GroupVersionKind{Version: "v1", Kind: "Nope"}); ok {
		t.Error("ForGVK(Nope) found something")
	}
}

func TestBuildSorted(t *testing.T) {
	t.Parallel()
	s := build(baseDiscovery(), nil, hints{}, 1, testTime)
	keys := make([]string, 0, s.Len())
	for _, k := range s.Kinds() {
		keys = append(keys, k.Key())
	}
	if !slices.IsSorted(keys) {
		t.Errorf("Kinds() not sorted: %v", keys)
	}
}

func TestBuildRetainsFailedGroupVersions(t *testing.T) {
	t.Parallel()
	prev := build(baseDiscovery(), nil, baseHints(), 1, testTime)

	d := baseDiscovery()
	d.lists = d.lists[:3] // metrics.k8s.io missing from this pass
	d.failed = map[schema.GroupVersion]error{{Group: "metrics.k8s.io", Version: "v1beta1"}: errors.New("503")}

	s := build(d, prev, baseHints(), 2, testTime)
	if _, ok := s.Lookup(schema.GroupVersionResource{Group: "metrics.k8s.io", Version: "v1beta1", Resource: "nodes"}); !ok {
		t.Error("kind from failed group-version was dropped, want retained")
	}

	d.failed = nil
	s = build(d, prev, baseHints(), 3, testTime)
	if _, ok := s.Lookup(schema.GroupVersionResource{Group: "metrics.k8s.io", Version: "v1beta1", Resource: "nodes"}); ok {
		t.Error("kind absent without failure was retained, want dropped")
	}
}

func TestBuildSkipsBadGroupVersion(t *testing.T) {
	t.Parallel()
	d := discovered{lists: []*metav1.APIResourceList{list("a/b/c", res("x", "X", false))}}
	if s := build(d, nil, hints{}, 1, testTime); s.Len() != 0 {
		t.Errorf("Len() = %d, want 0", s.Len())
	}
}

func TestDiff(t *testing.T) {
	t.Parallel()
	old := build(baseDiscovery(), nil, hints{}, 1, testTime)

	if ch := diff(nil, old); len(ch.Added) != old.Len() || ch.Empty() {
		t.Errorf("diff(nil) Added = %d, want %d", len(ch.Added), old.Len())
	}
	if ch := diff(old, old); !ch.Empty() {
		t.Errorf("diff(same) = %+v, want empty", ch)
	}

	d := baseDiscovery()
	d.lists = d.lists[1:]                                                              // core removed
	d.lists = append(d.lists, list("apps/v1", res("deployments", "Deployment", true))) // added
	next := build(d, nil, baseHints(), 2, testTime)                                    // CRD hints update certificates

	ch := diff(old, next)
	if got := keys(ch.Added); !slices.Equal(got, []string{"apps/v1/deployments"}) {
		t.Errorf("Added = %v", got)
	}
	if got := keys(ch.Removed); !slices.Equal(got, []string{"/v1/namespaces", "/v1/pods"}) {
		t.Errorf("Removed = %v", got)
	}
	if got := keys(ch.Updated); !slices.Equal(got, []string{"cert-manager.io/v1/certificates", "cert-manager.io/v1alpha1/certificates", "metrics.k8s.io/v1beta1/nodes"}) {
		t.Errorf("Updated = %v", got)
	}
	if ch.Snapshot != next {
		t.Error("Change.Snapshot is not the new snapshot")
	}
}

func keys(kinds []Kind) []string {
	out := make([]string, 0, len(kinds))
	for _, k := range kinds {
		out = append(out, k.Key())
	}
	return out
}

func TestKindHelpers(t *testing.T) {
	t.Parallel()
	k := Kind{GVK: schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, Resource: "pods", Verbs: []string{"get"}}
	if got := k.GVR(); got != (schema.GroupVersionResource{Version: "v1", Resource: "pods"}) {
		t.Errorf("GVR() = %v", got)
	}
	if !k.Supports("get") || k.Supports("delete") {
		t.Error("Supports() wrong")
	}
	if k.GroupDisplay() != "core" {
		t.Errorf("GroupDisplay() = %q, want core", k.GroupDisplay())
	}
	k.GVK.Group = "apps"
	if k.GroupDisplay() != "apps" {
		t.Errorf("GroupDisplay() = %q, want apps", k.GroupDisplay())
	}
	for s, want := range map[Source]string{SourceBuiltin: "builtin", SourceCRD: "crd", SourceAggregated: "aggregated"} {
		if s.String() != want {
			t.Errorf("Source(%d).String() = %q, want %q", s, s.String(), want)
		}
	}
}

func TestSnapshotForGVKAndPreferred(t *testing.T) {
	t.Parallel()
	v1 := Kind{GVK: schema.GroupVersionKind{Group: "g.io", Version: "v1", Kind: "T"}, Resource: "ts", Preferred: true}
	v2 := Kind{GVK: schema.GroupVersionKind{Group: "g.io", Version: "v2", Kind: "T"}, Resource: "ts"}
	s := NewSnapshot(1, v2, v1)
	if k, ok := s.ForGVK(v2.GVK); !ok || k.GVK != v2.GVK {
		t.Errorf("ForGVK(v2) = %v, %v", k, ok)
	}
	if _, ok := s.ForGVK(schema.GroupVersionKind{Group: "g.io", Version: "v3", Kind: "T"}); ok {
		t.Error("ForGVK found an unserved version")
	}
	if k, ok := s.Preferred("g.io", "T"); !ok || k.GVK != v1.GVK {
		t.Errorf("Preferred = %v, %v; want v1", k, ok)
	}
	if _, ok := s.Preferred("g.io", "Nope"); ok {
		t.Error("Preferred found an unknown kind")
	}
}
