package write

import (
	"strings"
	"testing"
	"time"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

const webService = `{"kind":"Service","apiVersion":"v1","metadata":{"name":"web","namespace":"default"},
  "spec":{"selector":{"app":"web"},"ports":[
    {"name":"http","port":80,"targetPort":"web-port"},
    {"name":"https","port":443,"targetPort":8443},
    {"name":"admin","port":9000}]}}`

func newForwardEnv(t *testing.T) (*env, *fakeStreamer) {
	t.Helper()
	e, f := newStreamEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/services/web", webService)
	t.Cleanup(e.srv.Close)
	return e, f
}

func TestPortForward(t *testing.T) {
	t.Parallel()
	e, _ := newForwardEnv(t)
	runToolCases(t, e, "port_forward", []toolCase{
		{Name: "pod", Args: map[string]any{"resource": "web-1", "ports": []string{"8080:80"}}, Want: []string{"Forwarding from 127.0.0.1:8080 -> 80\n", "id: pf-"}},
		{Name: "random local", Args: map[string]any{"resource": "pod/web-1", "ports": []string{":80"}}, Want: []string{"127.0.0.1:40000 -> 80"}},
		{Name: "same local", Args: map[string]any{"resource": "web-1", "ports": []string{"81"}}, Want: []string{"127.0.0.1:81 -> 81"}},
		{Name: "named pod port", Args: map[string]any{"resource": "web-1", "ports": []string{"9090:web-port"}}, Want: []string{"127.0.0.1:9090 -> 8080"}},
		{Name: "named port alone", Args: map[string]any{"resource": "web-1", "ports": []string{"web-port"}}, Want: []string{"127.0.0.1:8080 -> 8080"}},
		{Name: "service named target", Args: map[string]any{"resource": "svc/web", "ports": []string{"8000:http"}}, Want: []string{"127.0.0.1:8000 -> 8080"}},
		{Name: "service numeric target", Args: map[string]any{"resource": "service/web", "ports": []string{"443"}}, Want: []string{"127.0.0.1:443 -> 8443"}},
		{Name: "service default target", Args: map[string]any{"resource": "svc/web", "ports": []string{"9000"}}, Want: []string{"127.0.0.1:9000 -> 9000"}},
		{Name: "service missing port", Args: map[string]any{"resource": "svc/web", "ports": []string{"1234"}}, WantErr: true, Want: []string{"service web has no port 1234"}},
		{Name: "missing service", Args: map[string]any{"resource": "svc/gone", "ports": []string{"80"}}, WantErr: true, Want: []string{"not found"}},
		{Name: "unknown named port", Args: map[string]any{"resource": "web-1", "ports": []string{"nope"}}, WantErr: true, Want: []string{`no container port named "nope"`}},
		{Name: "bad local", Args: map[string]any{"resource": "web-1", "ports": []string{"x:80"}}, WantErr: true, Want: []string{"local port"}},
		{Name: "remote zero", Args: map[string]any{"resource": "web-1", "ports": []string{"0"}}, WantErr: true},
		{Name: "missing args", Args: map[string]any{"resource": "web-1"}, WantErr: true, Want: []string{"needs resource and ports"}},
		{Name: "prepare fails", Args: map[string]any{"resource": "pod/gone", "ports": []string{"80"}}, WantErr: true, Want: []string{"not found"}},
		{Name: "bad action", Args: map[string]any{"action": "pause"}, WantErr: true},
		{Name: "stop needs id", Args: map[string]any{"action": "stop"}, WantErr: true, Want: []string{"needs id"}},
		{Name: "stop unknown", Args: map[string]any{"action": "stop", "id": "pf-999"}, WantErr: true, Want: []string{`no port forward "pf-999"`}},
	})
}

func TestPortForwardLifecycle(t *testing.T) {
	t.Parallel()
	e, f := newForwardEnv(t)
	f.die = make(chan struct{})
	got, _ := e.call(t, "port_forward", map[string]any{"action": "list"})
	kubetest.WantContains(t, got, "No port forwards running.")

	e.call(t, "port_forward", map[string]any{"resource": "web-1", "ports": []string{"8080:80", "9090:web-port"}})
	e.call(t, "port_forward", map[string]any{"resource": "svc/web", "ports": []string{":http"}})
	got, _ = e.call(t, "port_forward", map[string]any{"action": "list"})
	kubetest.WantContains(t, got, "pf-1", "kind-test", "default/web-1", "127.0.0.1:8080->80,127.0.0.1:9090->8080", "running", "pf-2")
	if strings.Index(got, "pf-1") > strings.Index(got, "pf-2") {
		t.Errorf("forwards not in start order:\n%s", got)
	}

	got, _ = e.call(t, "port_forward", map[string]any{"action": "stop", "id": "pf-1"})
	kubetest.WantContains(t, got, "stopped 1 port forward(s)")
	got, _ = e.call(t, "port_forward", map[string]any{"action": "list"})
	if strings.Contains(got, "pf-1") || !strings.Contains(got, "pf-2") {
		t.Errorf("after stop:\n%s", got)
	}

	// A forward whose connection drops shows as failed.
	close(f.die)
	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(got, "failed: lost connection") && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
		got, _ = e.call(t, "port_forward", map[string]any{"action": "list"})
	}
	kubetest.WantContains(t, got, "failed: lost connection to pod")

	// A failed forward is listed once, then forgotten.
	got, _ = e.call(t, "port_forward", map[string]any{"action": "list"})
	kubetest.WantContains(t, got, "No port forwards running.")
}

func TestPortForwardFailures(t *testing.T) {
	t.Parallel()
	e, f := newForwardEnv(t)
	f.failFast = true
	got, isErr := e.call(t, "port_forward", map[string]any{"resource": "web-1", "ports": []string{"80"}})
	if !isErr || !strings.Contains(got, "port-forward to pod/web-1: pod is not running") {
		t.Errorf("failing forward = %q, %v", got, isErr)
	}

	e, _ = newForwardEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods/broken", strings.Replace(kubetest.Pod, `"web-1"`, `"broken"`, 1))
	got, isErr = e.call(t, "port_forward", map[string]any{"resource": "broken", "ports": []string{"80"}})
	if !isErr || !strings.Contains(got, "upgrade refused") {
		t.Errorf("unpreparable forward = %q, %v", got, isErr)
	}
}

func TestPortForwardLimitAndClose(t *testing.T) {
	t.Parallel()
	e, _ := newForwardEnv(t)
	for range maxForwards {
		if got, isErr := e.call(t, "port_forward", map[string]any{"resource": "web-1", "ports": []string{":80"}}); isErr {
			t.Fatalf("start: %s", got)
		}
	}
	got, isErr := e.call(t, "port_forward", map[string]any{"resource": "web-1", "ports": []string{":80"}})
	if !isErr || !strings.Contains(got, "stop some first") {
		t.Errorf("over the limit = %q, %v", got, isErr)
	}
	e.srv.Close()
	got, _ = e.call(t, "port_forward", map[string]any{"action": "list"})
	kubetest.WantContains(t, got, "No port forwards running.")
}
