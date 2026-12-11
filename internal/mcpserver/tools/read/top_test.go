package read

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

const podMetrics = `{"kind":"PodMetricsList","apiVersion":"metrics.k8s.io/v1beta1","metadata":{},"items":[
  {"metadata":{"name":"web-1","namespace":"default"},"containers":[
    {"name":"web","usage":{"cpu":"250m","memory":"64Mi"}},
    {"name":"proxy","usage":{"cpu":"5m","memory":"16Mi"}}]},
  {"metadata":{"name":"db-0","namespace":"default"},"containers":[
    {"name":"db","usage":{"cpu":"100m","memory":"512Mi"}}]}]}`

const nodeUsage = `{"kind":"NodeMetricsList","apiVersion":"metrics.k8s.io/v1beta1","metadata":{},"items":[
  {"metadata":{"name":"node-a"},"usage":{"cpu":"1500m","memory":"2Gi"}},
  {"metadata":{"name":"node-b"},"usage":{"cpu":"200m","memory":"1Gi"}}]}`

const nodeList = `{"kind":"NodeList","apiVersion":"v1","metadata":{},"items":[
  {"metadata":{"name":"node-a"},"status":{"allocatable":{"cpu":"4","memory":"8Gi"}}}]}`

func newTopEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	e.api.Route("GET json /apis/metrics.k8s.io/v1beta1/namespaces/default/pods", podMetrics)
	e.api.Route("GET json /apis/metrics.k8s.io/v1beta1/pods", podMetrics)
	e.api.Route("GET json /apis/metrics.k8s.io/v1beta1/namespaces/default/pods/db-0",
		`{"kind":"PodMetrics","apiVersion":"metrics.k8s.io/v1beta1","metadata":{"name":"db-0","namespace":"default"},"containers":[{"name":"db","usage":{"cpu":"100m","memory":"512Mi"}}]}`)
	e.api.Route("GET json /apis/metrics.k8s.io/v1beta1/nodes", nodeUsage)
	e.api.Route("GET json /api/v1/nodes", nodeList)
	return e
}

func TestTop(t *testing.T) {
	t.Parallel()
	e := newTopEnv(t)
	runToolCases(t, e, "top", []toolCase{
		{Name: "pods", Args: map[string]any{"resource": "pods"}, Want: []string{"NAME", "CPU(CORES)", "MEMORY(BYTES)", "web-1", "255m", "80Mi", "db-0", "512Mi"}, NotWant: []string{"NAMESPACE"}},
		{Name: "pods sorted by memory", Args: map[string]any{"resource": "po", "sortBy": "memory"}, Want: []string{"MEMORY(BYTES)\ndb-0"}},
		{Name: "pods sorted by cpu", Args: map[string]any{"resource": "pods", "sortBy": "cpu"}, Want: []string{"MEMORY(BYTES)\nweb-1"}},
		{Name: "containers", Args: map[string]any{"resource": "pods", "containers": true}, Want: []string{"POD", "web-1", "proxy", "5m", "16Mi"}},
		{Name: "all namespaces", Args: map[string]any{"resource": "pods", "allNamespaces": true}, Want: []string{"NAMESPACE", "default"}},
		{Name: "all namespaces containers", Args: map[string]any{"resource": "pods", "allNamespaces": true, "containers": true}, Want: []string{"NAMESPACE", "POD"}},
		{Name: "one pod", Args: map[string]any{"resource": "pod db-0"}, Want: []string{"db-0", "100m"}, NotWant: []string{"web-1"}},
		{Name: "one pod slash", Args: map[string]any{"resource": "pod/db-0"}, Want: []string{"db-0"}},
		{Name: "nodes", Args: map[string]any{"resource": "nodes"}, Want: []string{"CPU%", "node-a", "1500m", "37%", "2048Mi", "25%", "node-b", "<unknown>"}},
		{Name: "missing pod", Args: map[string]any{"resource": "pod gone"}, WantErr: true, Want: []string{`metrics for pods "gone"`}},
		{Name: "bad resource", Args: map[string]any{"resource": "deployments"}, WantErr: true, Want: []string{"want pods or nodes"}},
		{Name: "bad sort", Args: map[string]any{"resource": "pods", "sortBy": "name"}, WantErr: true},
		{Name: "no metrics api", Args: map[string]any{"resource": "pods", "context": "bare"}, WantErr: true, Want: []string{"metrics API not available"}},
		{Name: "unknown context", Args: map[string]any{"resource": "pods", "context": "nope"}, WantErr: true},
	})
}

func TestTopEdges(t *testing.T) {
	t.Parallel()
	e := newTopEnv(t)
	e.api.Route("GET json /apis/metrics.k8s.io/v1beta1/namespaces/quiet/pods", `{"kind":"PodMetricsList","apiVersion":"metrics.k8s.io/v1beta1","metadata":{},"items":[]}`)
	got, _ := e.call(t, "top", map[string]any{"resource": "pods", "namespace": "quiet"})
	kubetest.WantContains(t, got, "No resources found.")

	e.api.Handle("GET json /apis/metrics.k8s.io/v1beta1/nodes", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusServiceUnavailable, "ServiceUnavailable", "metrics-server down")
	})
	got, isErr := e.call(t, "top", map[string]any{"resource": "nodes"})
	if !isErr || !strings.Contains(got, "metrics for nodes") {
		t.Errorf("unavailable metrics = %q, %v", got, isErr)
	}
	e.api.Handle("GET json /apis/metrics.k8s.io/v1beta1/nodes", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, nodeUsage)
	})
	e.api.Handle("GET json /api/v1/nodes", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "nodes is forbidden")
	})
	got, isErr = e.call(t, "top", map[string]any{"resource": "nodes"})
	if isErr {
		t.Fatal(got)
	}
	kubetest.WantContains(t, got, "node-a", "<unknown>", "listing nodes failed")
	if q := quantity("garbage"); !q.IsZero() || percent(1, 0) != "<unknown>" {
		t.Error("bad quantities not handled")
	}
}
