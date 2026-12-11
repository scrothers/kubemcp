package kube_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/registry"
)

func TestConnect(t *testing.T) {
	t.Parallel()
	pods := kubetest.K("", "v1", "Pod", "pods", true)

	// Ready: Start runs once, however many calls.
	cat := kubetest.NewConnectingCatalog(registry.Status{}, pods)
	var starts atomic.Int32
	b := &kube.Backend{Name: "a", Catalog: cat, Start: func() {
		starts.Add(1)
		cat.Finish(registry.Status{State: registry.StateReady, LastSuccess: time.Now()})
	}}
	for range 3 {
		if err := b.Connect(t.Context()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
	}
	if starts.Load() != 1 {
		t.Errorf("Start ran %d times", starts.Load())
	}

	// Failed: the error explains why and asks for a rediscovery.
	failed := kubetest.NewConnectingCatalog(registry.Status{})
	failed.Finish(registry.Status{State: registry.StateFailed, LastError: errors.New("dial tcp: connection refused")})
	b = &kube.Backend{Name: "b", Catalog: failed}
	err := b.Connect(t.Context())
	if err == nil || !strings.Contains(err.Error(), `context "b": can't reach the cluster: dial tcp: connection refused`) || !strings.Contains(err.Error(), "k8s://b") {
		t.Errorf("failed Connect = %v", err)
	}
	if failed.Kicks() != 1 {
		t.Errorf("Kicks = %d, want 1", failed.Kicks())
	}

	// Still connecting when the caller gives up.
	slow := kubetest.NewConnectingCatalog(registry.Status{State: registry.StateConnecting})
	b = &kube.Backend{Name: "c", Catalog: slow}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err := b.Connect(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("slow Connect = %v", err)
	}
	// Ready closed, but somehow not ready or failed.
	slow.Finish(registry.Status{State: registry.StateConnecting})
	if err := b.Connect(t.Context()); err == nil || !strings.Contains(err.Error(), "still connecting") {
		t.Errorf("connecting Connect = %v", err)
	}

	// A catalog that isn't a Connector is connected once it has kinds.
	if err := (&kube.Backend{Name: "d", Catalog: kubetest.NewFakeCatalog(pods)}).Connect(t.Context()); err != nil {
		t.Errorf("plain catalog: %v", err)
	}
}

func TestStatusReport(t *testing.T) {
	t.Parallel()
	metrics := schema.GroupVersion{Group: "metrics.k8s.io", Version: "v1beta1"}
	cat := kubetest.NewConnectingCatalog(registry.Status{})
	cat.SetSnapshot(registry.NewSnapshotWithFailures(3, map[schema.GroupVersion]error{metrics: errors.New("503")}, kubetest.K("", "v1", "Pod", "pods", true)))
	cat.Finish(registry.Status{State: registry.StateReady, LastSuccess: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC), LastError: errors.New("later failure")})
	b := &kube.Backend{Name: "prod", Namespace: "web", Catalog: cat, Config: &rest.Config{Host: "https://10.0.0.1:6443"}}
	kubetest.WantContains(t, b.StatusReport(),
		"context: prod", "server: https://10.0.0.1:6443", "namespace: web", "state: ready", "kinds: 1", "generation: 3",
		"lastSuccess: \"2026-12-10T12:00:00Z\"", "lastError: later failure", "- 'metrics.k8s.io/v1beta1: 503'", "from the last successful discovery")

	idle := &kube.Backend{Name: "idle", Catalog: kubetest.NewConnectingCatalog(registry.Status{})}
	kubetest.WantContains(t, idle.StatusReport(), "state: not started", "connects on first use")
	plain := &kube.Backend{Name: "plain", Catalog: kubetest.NewFakeCatalog()}
	kubetest.WantContains(t, plain.StatusReport(), "state: connecting")
}
