//go:build integration

package tools_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/mcpserver"
)

func configMap(name, value string) string {
	return fmt.Sprintf("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: %s\n  namespace: default\ndata:\n  a: %q\n", name, value)
}

func pauseDeployment(name string) string {
	return fmt.Sprintf(`apiVersion: apps/v1
kind: Deployment
metadata: {name: %[1]s, namespace: default}
spec:
  replicas: 1
  selector: {matchLabels: {app: %[1]s}}
  template:
    metadata: {labels: {app: %[1]s}}
    spec:
      terminationGracePeriodSeconds: 0
      containers: [{name: pause, image: registry.k8s.io/pause:3.10, imagePullPolicy: IfNotPresent}]
`, name)
}

func TestScaleRolloutDelete(t *testing.T) {
	s := newStack(t, mcpserver.WithAllowWrite(true))
	name := fmt.Sprintf("it-deploy-%d", time.Now().UnixNano())
	deploys := s.c.Dynamic.Resource(schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}).Namespace("default")
	cleanupDelete(t, deploys, name, metav1.DeleteOptions{})
	ref := "deployment.apps/" + name

	wantContains(t, s.call(t, "apply", map[string]any{"manifest": pauseDeployment(name)}), ref+" created")
	got := s.call(t, "rollout", map[string]any{"action": "status", "resource": "deploy/" + name, "timeout": "30s"})
	wantContains(t, got, fmt.Sprintf("deployment %q successfully rolled out", name))

	wantContains(t, s.call(t, "logs", map[string]any{"resource": "deploy/" + name}), "(no log lines)")

	got, isErr := s.try(t, "scale", map[string]any{"resource": "deploy/" + name, "replicas": 0, "currentReplicas": 5})
	if !isErr || !strings.Contains(got, "expected replicas to be 5, was 1") {
		t.Errorf("failed precondition = %q, %v", got, isErr)
	}
	wantContains(t, s.call(t, "scale", map[string]any{"resource": "deploy/" + name, "replicas": 0, "currentReplicas": 1}), ref+" scaled")

	wantContains(t, s.call(t, "rollout", map[string]any{"action": "restart", "resource": "deploy/" + name}), ref+" restarted")
	live, err := deploys.Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if r, _, _ := unstructured.NestedInt64(live.Object, "spec", "replicas"); r != 0 {
		t.Errorf("replicas = %d, want 0", r)
	}
	if at, _, _ := unstructured.NestedString(live.Object, "spec", "template", "metadata", "annotations", "kubectl.kubernetes.io/restartedAt"); at == "" {
		t.Error("restart left no restartedAt annotation")
	}

	wantContains(t, s.call(t, "describe", map[string]any{"resource": "deploy/" + name}), "Name:", name, "replicas: 0", "ScalingReplicaSet")

	wantContains(t, s.call(t, "delete", map[string]any{"resource": "deploy/" + name, "dryRun": true}), fmt.Sprintf("deployment.apps %q deleted (server dry run)", name))
	wantContains(t, s.call(t, "delete", map[string]any{"resource": "deploy/" + name}), fmt.Sprintf("deployment.apps %q deleted", name))
	if gone, err := deploys.Get(t.Context(), name, metav1.GetOptions{}); err == nil && gone.GetDeletionTimestamp() == nil {
		t.Error("deployment still present and not deleting")
	}
}

func TestApplyDiff(t *testing.T) {
	s := newStack(t, mcpserver.WithAllowWrite(true))
	name := fmt.Sprintf("it-apply-%d", time.Now().UnixNano())
	cms := s.c.Dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("default")
	cleanupDelete(t, cms, name, metav1.DeleteOptions{})
	ref := "configmap/" + name

	got := s.call(t, "diff", map[string]any{"manifest": configMap(name, "1")})
	wantContains(t, got, "--- live/default/"+ref, "@@ -0,0 +1,", `+  a: "1"`)

	got = s.call(t, "apply", map[string]any{"manifest": configMap(name, "1"), "dryRun": true})
	wantContains(t, got, ref+" created (server dry run)")
	if _, err := cms.Get(t.Context(), name, metav1.GetOptions{}); err == nil {
		t.Fatal("dry run persisted the object")
	}

	got = s.call(t, "apply", map[string]any{"manifest": configMap(name, "1")})
	wantContains(t, got, ref+" created")

	got = s.call(t, "apply", map[string]any{"manifest": configMap(name, "1")})
	wantContains(t, got, ref+" unchanged")
	got = s.call(t, "diff", map[string]any{"manifest": configMap(name, "1")})
	wantContains(t, got, "No differences.")

	got = s.call(t, "diff", map[string]any{"manifest": configMap(name, "2")})
	wantContains(t, got, `-  a: "1"`, `+  a: "2"`)
	if strings.Contains(got, "resourceVersion") || strings.Contains(got, "managedFields") {
		t.Errorf("diff shows volatile metadata:\n%s", got)
	}

	got = s.call(t, "apply", map[string]any{"manifest": configMap(name, "2"), "dryRun": true})
	wantContains(t, got, ref+" configured (server dry run)")
	got = s.call(t, "apply", map[string]any{"manifest": configMap(name, "2")})
	wantContains(t, got, ref+" configured")

	live, err := cms.Get(t.Context(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if v := live.Object["data"].(map[string]any)["a"]; v != "2" {
		t.Errorf("data.a = %v, want 2", v)
	}
	managers := map[string]bool{}
	for _, mf := range live.GetManagedFields() {
		managers[mf.Manager] = true
	}
	if !managers[mcpserver.FieldManager] {
		t.Errorf("field managers = %v, want %s", managers, mcpserver.FieldManager)
	}

	// Another manager owning a field conflicts unless forced.
	other := live.DeepCopy()
	other.SetManagedFields(nil)
	other.SetResourceVersion("")
	other.Object["data"] = map[string]any{"a": "theirs"}
	if _, err := cms.Apply(t.Context(), name, other, metav1.ApplyOptions{FieldManager: "someone-else", Force: true}); err != nil {
		t.Fatalf("competing apply: %v", err)
	}
	got, isErr := s.try(t, "apply", map[string]any{"manifest": configMap(name, "3")})
	if !isErr {
		t.Fatalf("conflicting apply succeeded: %s", got)
	}
	wantContains(t, got, "someone-else", "forceConflicts")
	got = s.call(t, "apply", map[string]any{"manifest": configMap(name, "3"), "forceConflicts": true})
	wantContains(t, got, ref+" configured")
}
