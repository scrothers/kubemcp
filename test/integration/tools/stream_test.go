//go:build integration

package tools_test

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/mcpserver"
)

// testImage is loaded into the kind cluster by make kind-up.
const testImage = "busybox:1.37.0"

// busyboxPod starts a pod with a shell and tar and waits until it's ready.
func busyboxPod(t *testing.T, s *stack) string {
	t.Helper()
	name := fmt.Sprintf("it-shell-%d", time.Now().UnixNano())
	pods := s.c.Dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "pods"}).Namespace("default")
	pod := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Pod",
		"metadata": map[string]any{"name": name, "labels": map[string]any{"app": name}},
		"spec": map[string]any{
			"terminationGracePeriodSeconds": int64(0),
			"containers": []any{map[string]any{
				"name": "shell", "image": testImage, "imagePullPolicy": "IfNotPresent",
				"command": []any{"sleep", "3600"},
			}},
		},
	}}
	if _, err := pods.Create(t.Context(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create pod: %v", err)
	}
	cleanupDelete(t, pods, name, metav1.DeleteOptions{GracePeriodSeconds: new(int64)})
	got := s.call(t, "wait", map[string]any{"resource": "pod/" + name, "for": "condition=Ready", "timeout": "60s"})
	wantContains(t, got, "pod/"+name+" condition met")
	return name
}

func TestExecAndCopy(t *testing.T) {
	s := newStack(t, mcpserver.WithAllowWrite(true))
	pod := busyboxPod(t, s)

	got := s.call(t, "exec", map[string]any{"resource": pod, "command": []string{"sh", "-c", "echo out; echo err >&2"}})
	wantContains(t, got, "out\n--- stderr ---\nerr\n--- exit code 0 ---")

	got = s.call(t, "exec", map[string]any{"resource": "pod/" + pod, "command": []string{"cat"}, "stdin": "from stdin"})
	wantContains(t, got, "from stdin\n")

	got, isErr := s.try(t, "exec", map[string]any{"resource": pod, "command": []string{"sh", "-c", "exit 7"}})
	if !isErr {
		t.Errorf("exit 7 not an error: %s", got)
	}
	wantContains(t, got, "--- exit code 7 ---")

	// Round trip a directory: up, check in the container, back down.
	local := t.TempDir()
	src := filepath.Join(local, "payload")
	if err := os.MkdirAll(filepath.Join(src, "nested"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "nested", "hello.txt"), []byte("hello from the host\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got = s.call(t, "cp", map[string]any{"src": src, "dst": pod + ":/tmp/"})
	wantContains(t, got, "copied 1 file(s), 20 bytes")

	got = s.call(t, "exec", map[string]any{"resource": pod, "command": []string{"cat", "/tmp/payload/nested/hello.txt"}})
	wantContains(t, got, "hello from the host")

	back := filepath.Join(local, "back")
	got = s.call(t, "cp", map[string]any{"src": "default/" + pod + ":/tmp/payload", "dst": back})
	wantContains(t, got, "copied 1 file(s), 20 bytes")
	if b, err := os.ReadFile(filepath.Join(back, "nested", "hello.txt")); err != nil || string(b) != "hello from the host\n" {
		t.Errorf("round trip = %q, %v", b, err)
	}

	got, isErr = s.try(t, "cp", map[string]any{"src": pod + ":/does/not/exist", "dst": filepath.Join(local, "x")})
	if !isErr || !strings.Contains(got, "tar in pod/"+pod) {
		t.Errorf("missing remote path = %q, %v", got, isErr)
	}
}

func TestPortForward(t *testing.T) {
	s := newStack(t, mcpserver.WithAllowWrite(true))
	pod := busyboxPod(t, s)
	s.call(t, "exec", map[string]any{"resource": pod, "command": []string{"sh", "-c", "echo served-through-forward > /tmp/index.html && httpd -p 8080 -h /tmp"}})

	got := s.call(t, "port_forward", map[string]any{"resource": pod, "ports": []string{":8080"}})
	m := regexp.MustCompile(`127\.0\.0\.1:(\d+) -> 8080`).FindStringSubmatch(got)
	if m == nil {
		t.Fatalf("no local port in %q", got)
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:"+m[1]+"/index.html", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET through forward: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(body), "served-through-forward") {
		t.Errorf("body = %q", body)
	}

	wantContains(t, s.call(t, "port_forward", map[string]any{"action": "list"}), "pf-1", "running")
	wantContains(t, s.call(t, "port_forward", map[string]any{"action": "stop", "id": "all"}), "stopped 1")
	if resp, err := http.DefaultClient.Do(req.Clone(t.Context())); err == nil {
		_ = resp.Body.Close()
		t.Error("forward still accepting connections after stop")
	}
}
