package kube_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	"github.com/scrothers/kubemcp/internal/cluster"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

func TestExplain(t *testing.T) {
	t.Parallel()
	api := kubetest.NewFakeAPI(t)
	c, err := cluster.New("kind-test", &rest.Config{Host: api.URL}, cluster.WithRequestTimeout(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	b := &kube.Backend{Name: c.Name, Timeout: c.Timeout, Dynamic: c.Dynamic, REST: c.REST(), Catalog: kubetest.NewFakeCatalog(kubetest.TestKinds()...)}
	api.Handle("GET json /api/v1/namespaces/default/pods/hang", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	status := func(code int, reason string) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) { kubetest.WriteStatus(w, code, reason, "nope") }
	}
	api.Handle("GET json /api/v1/namespaces/default/pods/busy", status(http.StatusTooManyRequests, "TooManyRequests"))
	api.Handle("GET json /api/v1/namespaces/default/pods/expired", status(http.StatusUnauthorized, "Unauthorized"))
	api.Handle("GET json /api/v1/namespaces/default/pods/denied", status(http.StatusForbidden, "Forbidden"))
	api.Handle("GET json /api/v1/namespaces/default/pods/broken", status(http.StatusInternalServerError, "InternalError"))

	cs, err := kube.NewClusters([]*kube.Backend{b})
	if err != nil {
		t.Fatal(err)
	}
	_, pods, err := cs.Resolve(t.Context(), "", "pods")
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct{ name, want string }{
		{"hang", `context "kind-test": the API server did not answer within 50ms (--request-timeout)`},
		{"busy", "throttling requests (429); retry in a few seconds"},
		{"expired", `credentials for context "kind-test" were rejected (401): log in again`},
		{"denied", "RBAC denies this"},
	}
	for _, tt := range tests {
		_, err := kube.Query{Backend: b, Kind: pods, Namespace: "default", Name: tt.name}.Get(t.Context())
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: err = %v, want %q", tt.name, err, tt.want)
		}
	}
	_, err = kube.Query{Backend: b, Kind: pods, Namespace: "default", Name: "broken"}.Get(t.Context())
	if err == nil || strings.Contains(err.Error(), "\n  (") {
		t.Errorf("unrecognized error got a hint: %v", err)
	}

	var nilBackend *kube.Backend
	plain := fmt.Errorf("x")
	if got := nilBackend.Explain(plain); got.Error() != "x" || b.Explain(nil) != nil || b.Explain(plain).Error() != "x" {
		t.Error("Explain changed an error it doesn't recognize")
	}
	untimed := &kube.Backend{Name: "u"}
	if err := untimed.Explain(fmt.Errorf("wrapped: %w", timeoutError{})); !strings.Contains(err.Error(), "within the request timeout") {
		t.Errorf("untimed backend: %v", err)
	}
}

// timeoutError is a net.Error that timed out.
type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestTransient(t *testing.T) {
	t.Parallel()
	gr := schema.GroupResource{Resource: "pods"}
	for err, want := range map[error]bool{
		nil:                                     false,
		context.Canceled:                        false,
		context.DeadlineExceeded:                true,
		apierrors.NewTooManyRequests("slow", 1): true,
		apierrors.NewInternalError(errors.New("x")):         true,
		apierrors.NewServiceUnavailable("down"):             true,
		apierrors.NewNotFound(gr, "x"):                      false,
		apierrors.NewForbidden(gr, "x", errors.New("rbac")): false,
		timeoutError{}: true,
	} {
		if got := kube.Transient(err); got != want {
			t.Errorf("Transient(%v) = %v, want %v", err, got, want)
		}
	}
}
