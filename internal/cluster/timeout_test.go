package cluster

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// hangingServer answers /fast at once and holds every other request until
// the client gives up.
func hangingServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fast" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Success"}`)
			return
		}
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestRequestTimeout(t *testing.T) {
	t.Parallel()
	srv := hangingServer(t)
	c, err := New("x", &rest.Config{Host: srv.URL}, WithRequestTimeout(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if c.Timeout != 50*time.Millisecond {
		t.Errorf("Timeout = %v", c.Timeout)
	}
	if _, err := c.REST().Get().AbsPath("/fast").Do(t.Context()).Raw(); err != nil {
		t.Errorf("fast request: %v", err)
	}
	start := time.Now()
	_, err = c.Dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "pods"}).List(t.Context(), metav1.ListOptions{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("hung list: err = %v, want deadline exceeded", err)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Errorf("hung list took %v", d)
	}
}

func TestLongLivedRequestsHaveNoDeadline(t *testing.T) {
	t.Parallel()
	srv := hangingServer(t)
	c, err := New("x", &rest.Config{Host: srv.URL}, WithRequestTimeout(20*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = c.Dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "pods"}).Watch(ctx, metav1.ListOptions{})
	if err == nil || time.Since(start) < 150*time.Millisecond {
		t.Errorf("watch ended after %v (err %v); want it to outlive the request timeout", time.Since(start), err)
	}
	for _, path := range []string{"/api/v1/namespaces/a/pods/p/exec", "/api/v1/namespaces/a/pods/p/portforward", "/api/v1/namespaces/a/pods/p/attach"} {
		req := httptest.NewRequest(http.MethodPost, path, nil)
		if !longLived(req) {
			t.Errorf("%s not long-lived", path)
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/namespaces/a/pods/p/log?follow=true", nil)
	upgrade := httptest.NewRequest(http.MethodGet, "/x", nil)
	upgrade.Header.Set("Upgrade", "websocket")
	if !longLived(req) || !longLived(upgrade) || longLived(httptest.NewRequest(http.MethodGet, "/api/v1/pods", nil)) {
		t.Error("longLived misclassifies follow, upgrade or a plain list")
	}
}

func TestNoRequestTimeout(t *testing.T) {
	t.Parallel()
	c, err := New("x", &rest.Config{Host: "https://x.invalid"}, WithRequestTimeout(0))
	if err != nil || c.Timeout != 0 || c.Config.WrapTransport != nil {
		t.Errorf("New with no timeout = %+v, %v", c, err)
	}
	if c.Config.RateLimiter == nil {
		t.Error("no shared rate limiter")
	}
}
