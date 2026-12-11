package write

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

func TestRolloutUndoPauseResume(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	kubetest.RolloutRoutes(e.api)
	runToolCases(t, e, "rollout", []toolCase{
		{Name: "undo deployment", Args: map[string]any{"action": "undo", "resource": "deploy/app"},
			Want: []string{"deployment.apps/app rolled back to revision 1 (images app=app:2 → app=app:1)"}},
		{Name: "undo dry run", Args: map[string]any{"action": "undo", "resource": "deploy/app", "dryRun": true}, Want: []string{"rolled back to revision 1 (server dry run)"}},
		{Name: "undo to current", Args: map[string]any{"action": "undo", "resource": "deploy/app", "revision": 2},
			Want: []string{"skipped rollback (current template already matches revision 2)"}},
		{Name: "undo missing revision", Args: map[string]any{"action": "undo", "resource": "deploy/app", "revision": 5}, WantErr: true, Want: []string{"revision 5 not found"}},
		{Name: "undo paused", Args: map[string]any{"action": "undo", "resource": "deploy/frozen"}, WantErr: true, Want: []string{"is paused: resume it"}},
		{Name: "undo statefulset", Args: map[string]any{"action": "undo", "resource": "statefulset/db"},
			Want: []string{"statefulset.apps/db rolled back to revision 1 (images db=db:2 → db=db:1)"}},
		{Name: "undo missing", Args: map[string]any{"action": "undo", "resource": "deploy/gone"}, WantErr: true, Want: []string{"not found"}},
		{Name: "pause", Args: map[string]any{"action": "pause", "resource": "deploy/app"}, Want: []string{"deployment.apps/app paused"}},
		{Name: "pause paused", Args: map[string]any{"action": "pause", "resource": "deploy/frozen"}, Want: []string{"deployment.apps/frozen already paused"}},
		{Name: "resume", Args: map[string]any{"action": "resume", "resource": "deploy/frozen", "dryRun": true}, Want: []string{"deployment.apps/frozen resumed (server dry run)"}},
		{Name: "resume running", Args: map[string]any{"action": "resume", "resource": "deploy/app"}, Want: []string{"already resumed"}},
		{Name: "pause statefulset", Args: map[string]any{"action": "pause", "resource": "statefulset/db"}, WantErr: true, Want: []string{"apply to deployments only"}},
		{Name: "pause missing", Args: map[string]any{"action": "pause", "resource": "deploy/gone"}, WantErr: true, Want: []string{"not found"}},
	})
}

func TestRolloutUndoPatches(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	kubetest.RolloutRoutes(e.api)
	e.call(t, "rollout", map[string]any{"action": "undo", "resource": "deploy/app"})
	e.call(t, "rollout", map[string]any{"action": "undo", "resource": "statefulset/db"})
	e.call(t, "rollout", map[string]any{"action": "pause", "resource": "deploy/app"})
	var patches []kubetest.RecordedRequest
	for _, r := range e.writes() {
		if r.Method == http.MethodPatch {
			patches = append(patches, r)
		}
	}
	if len(patches) != 3 {
		t.Fatalf("%d patches: %+v", len(patches), patches)
	}

	if patches[0].ContentType != "application/json-patch+json" {
		t.Errorf("deployment undo content type = %s", patches[0].ContentType)
	}
	var ops []struct {
		Op, Path string
		Value    map[string]any
	}
	if err := json.Unmarshal([]byte(patches[0].Body), &ops); err != nil || len(ops) != 2 {
		t.Fatalf("deployment undo patch %s: %v", patches[0].Body, err)
	}
	if ops[0].Path != "/spec/template" || !strings.Contains(patches[0].Body, `"image":"app:1"`) || strings.Contains(patches[0].Body, "pod-template-hash") {
		t.Errorf("template op = %+v", ops[0])
	}
	ann := ops[1].Value
	if ops[1].Path != "/metadata/annotations" || ann["kubernetes.io/change-cause"] != "first" || ann["deployment.kubernetes.io/revision"] != "2" ||
		ann["deployment.kubernetes.io/desired-replicas"] != nil || ann["team"] != nil {
		t.Errorf("annotations op = %+v", ops[1])
	}

	if patches[1].ContentType != "application/strategic-merge-patch+json" || !strings.Contains(patches[1].Body, `"$patch":"replace"`) || !strings.Contains(patches[1].Body, `"image":"db:1"`) {
		t.Errorf("statefulset undo patch = %+v", patches[1])
	}
	if patches[2].Body != `{"spec":{"paused":true}}` {
		t.Errorf("pause patch = %s", patches[2].Body)
	}
}

func TestRolloutWritesReadOnlyContext(t *testing.T) {
	t.Parallel()
	e := newEnv(t, writableOnly("empty"))
	kubetest.RolloutRoutes(e.api)
	for _, action := range []string{"undo", "pause", "resume"} {
		if text, _ := e.call(t, "rollout", map[string]any{"action": action, "resource": "deploy/app"}); !strings.Contains(text, "read-only") {
			t.Errorf("%s on a read-only context: %s", action, text)
		}
	}
	for _, r := range e.writes() {
		if r.Method != http.MethodGet {
			t.Errorf("write to a read-only context: %s %s", r.Method, r.Path)
		}
	}
}
