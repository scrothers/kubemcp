package resolve

import (
	"errors"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/registry"
)

func kind(group, version, kindName, resource string, preferred bool, src registry.Source, short ...string) registry.Kind {
	return registry.Kind{
		GVK:        schema.GroupVersionKind{Group: group, Version: version, Kind: kindName},
		Resource:   resource,
		Singular:   strings.ToLower(kindName),
		Preferred:  preferred,
		Source:     src,
		ShortNames: short,
	}
}

func testSnapshot() *registry.Snapshot {
	b, c := registry.SourceBuiltin, registry.SourceCRD
	return registry.NewSnapshot(1,
		kind("", "v1", "Pod", "pods", true, b, "po"),
		kind("", "v1", "Event", "events", true, b, "ev"),
		kind("events.k8s.io", "v1", "Event", "events", true, b, "ev"),
		kind("apps", "v1", "Deployment", "deployments", true, b, "deploy"),
		kind("cert-manager.io", "v1", "Certificate", "certificates", true, c, "cert"),
		kind("cert-manager.io", "v1alpha2", "Certificate", "certificates", false, c, "cert"),
		kind("certificates.k8s.io", "v1", "CertificateSigningRequest", "certificatesigningrequests", true, b, "csr"),
		kind("a.example.com", "v1", "Thing", "things", true, c),
		kind("b.example.com", "v1", "Thing", "things", true, c),
		kind("networking.k8s.io", "v1", "Ingress", "ingresses", true, b, "ing"),
		kind("x.example.com", "v1", "Ingress", "ingresses", true, c),
	)
}

func TestKind(t *testing.T) {
	t.Parallel()
	snap := testSnapshot()
	tests := []struct {
		query string
		want  string // group/version/resource
	}{
		{"pods", "/v1/pods"},
		{"Pod", "/v1/pods"},
		{"pod", "/v1/pods"},
		{"po", "/v1/pods"},
		{" PODS ", "/v1/pods"},
		{"pods.v1", "/v1/pods"},
		{"pods.core", "/v1/pods"},
		{"deploy", "apps/v1/deployments"},
		{"deployments.apps", "apps/v1/deployments"},
		{"deployment.v1.apps", "apps/v1/deployments"},
		{"Certificate", "cert-manager.io/v1/certificates"},
		{"cert", "cert-manager.io/v1/certificates"},
		{"Certificate.cert-manager.io", "cert-manager.io/v1/certificates"},
		{"certificates.v1alpha2.cert-manager.io", "cert-manager.io/v1alpha2/certificates"},
		{"events", "/v1/events"},                            // core wins
		{"events.events.k8s.io", "events.k8s.io/v1/events"}, // explicit group
		{"ingress", "networking.k8s.io/v1/ingresses"},       // single built-in wins over a CRD
		{"things.a.example.com", "a.example.com/v1/things"},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			t.Parallel()
			got, err := Kind(snap, tt.query)
			if err != nil {
				t.Fatalf("Kind(%q) error = %v", tt.query, err)
			}
			if got.Key() != tt.want {
				t.Errorf("Kind(%q) = %s, want %s", tt.query, got.Key(), tt.want)
			}
		})
	}
}

func TestKindErrors(t *testing.T) {
	t.Parallel()
	snap := testSnapshot()
	tests := []struct {
		query        string
		wantErr      error
		wantContains string
	}{
		{"", ErrNotFound, "empty"},
		{"things", ErrAmbiguous, "things.a.example.com, things.b.example.com"},
		{"cer", ErrNotFound, "did you mean certificates.cert-manager.io, certificatesigningrequests.certificates.k8s.io"},
		{"zzz", ErrNotFound, "api_resources tool"},
		{"pods.apps", ErrNotFound, ""},
		{".apps", ErrNotFound, "no kind name"},
		{".", ErrNotFound, "no kind name"},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			t.Parallel()
			_, err := Kind(snap, tt.query)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Kind(%q) error = %v, want %v", tt.query, err, tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantContains) {
				t.Errorf("Kind(%q) error = %q, want it to contain %q", tt.query, err, tt.wantContains)
			}
		})
	}
}

func TestKindNonPreferredOnly(t *testing.T) {
	t.Parallel()
	snap := registry.NewSnapshot(1, kind("x.io", "v1beta1", "Foo", "foos", false, registry.SourceCRD))
	got, err := Kind(snap, "foo")
	if err != nil || got.GVK.Version != "v1beta1" {
		t.Errorf("Kind(foo) = %v, %v; want v1beta1", got.Key(), err)
	}
}

func TestSuggestionsCapped(t *testing.T) {
	t.Parallel()
	kinds := make([]registry.Kind, 0, 8)
	for _, g := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		kinds = append(kinds, kind(g+".io", "v1", "Widget", "widgets", true, registry.SourceCRD))
	}
	_, err := Kind(registry.NewSnapshot(1, kinds...), "widg")
	if got := strings.Count(err.Error(), "widgets."); got != maxSuggestions {
		t.Errorf("suggestions = %d, want %d: %v", got, maxSuggestions, err)
	}
}

func TestKindErrorsNameFailedGroups(t *testing.T) {
	t.Parallel()
	metrics := schema.GroupVersion{Group: "metrics.k8s.io", Version: "v1beta1"}
	snap := registry.NewSnapshotWithFailures(1, map[schema.GroupVersion]error{metrics: errors.New("503")},
		registry.Kind{GVK: schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, Resource: "pods", Preferred: true})
	_, err := Kind(snap, "podmetrics")
	if !errors.Is(err, ErrNotFound) || !strings.Contains(err.Error(), "discovery failed for metrics.k8s.io/v1beta1 (503): kinds there may be missing") {
		t.Errorf("err = %v", err)
	}
	_, err = Kind(snap, "pod.x")
	if err == nil || !strings.Contains(err.Error(), "metrics.k8s.io/v1beta1") {
		t.Errorf("suggestion err = %v", err)
	}
	if !snap.Failing(metrics) || snap.Failing(schema.GroupVersion{Version: "v1"}) {
		t.Error("Failing")
	}
}
