package write

import (
	"slices"
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

func TestReadOnlyContextsRefuseWrites(t *testing.T) {
	t.Parallel()
	e := newEnv(t, writableOnly("empty", "bare"))
	calls := map[string]map[string]any{
		"apply":        {"manifest": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: x}\n"},
		"create":       {"manifest": "apiVersion: v1\nkind: ConfigMap\nmetadata: {name: x}\n"},
		"patch":        {"resource": "deploy/web", "patch": `{"spec":{}}`},
		"label":        {"resource": "pod/web-1", "changes": []string{"a=b"}},
		"annotate":     {"resource": "pod/web-1", "changes": []string{"a=b"}},
		"exec":         {"resource": "pod/web-1", "command": []string{"true"}},
		"cp":           {"src": "/tmp/x", "dst": "web-1:/tmp/x"},
		"delete":       {"resource": "pod/web-1"},
		"scale":        {"resource": "deploy/web", "replicas": 1},
		"port_forward": {"resource": "pod/web-1", "ports": []string{"8080"}},
		"rollout":      {"action": "restart", "resource": "deploy/web"},
	}
	for tool, args := range calls {
		text, isErr := e.call(t, tool, args)
		if !isErr || !strings.Contains(text, `context "kind-test" is read-only`) || !strings.Contains(text, "matching empty, bare") {
			t.Errorf("%s on a read-only context: %v %q", tool, isErr, text)
		}
	}
	// rollout restart resolves the workload before it can see the
	// context; every other tool is refused before any request.
	for _, r := range e.api.Recorded() {
		if !strings.Contains(r.Path, "deployments") {
			t.Errorf("request to a read-only context: %s %s", r.Method, r.Path)
		}
	}
	if text, isErr := e.call(t, "port_forward", map[string]any{"action": "list"}); isErr {
		t.Errorf("port_forward list refused: %s", text)
	}
	if text, isErr := e.call(t, "rollout", map[string]any{"action": "status", "resource": "deploy/web"}); strings.Contains(text, "read-only") {
		t.Errorf("rollout status refused: %v %s", isErr, text)
	}
}

func TestWritableContextIsAllowed(t *testing.T) {
	t.Parallel()
	e := newEnv(t, writableOnly("kind-*"))
	e.api.Handle("DELETE json /api/v1/namespaces/default/pods/web-1", statusOK)
	if text, isErr := e.call(t, "delete", map[string]any{"resource": "pod/web-1"}); isErr {
		t.Errorf("delete on a writable context: %s", text)
	}
	if text, _ := e.call(t, "delete", map[string]any{"resource": "pod/web-1", "context": "empty"}); !strings.Contains(text, `context "empty" is read-only`) {
		t.Errorf("delete on empty: %s", text)
	}
	if text, _ := e.call(t, "delete", map[string]any{"resource": "pod/web-1", "context": "nope"}); !strings.Contains(text, `unknown context "nope"`) {
		t.Errorf("delete on an unknown context: %s", text)
	}
}

func TestNoWritableContexts(t *testing.T) {
	t.Parallel()
	e := newEnv(t, writableOnly())
	if text, _ := e.call(t, "delete", map[string]any{"resource": "pod/web-1"}); !strings.Contains(text, "start kubemcp with --allow-write") {
		t.Errorf("delete with no writable contexts: %s", text)
	}
}

// Dry runs persist nothing, so they pass the gate on read-only contexts:
// every one reaches the API with dryRun=All. The same calls without
// dryRun are refused before anything is recorded.
func TestDryRunOnReadOnlyContext(t *testing.T) {
	t.Parallel()
	e := newEnv(t, writableOnly("empty"), fastPoll)
	e.api.Handle("PATCH json /api/v1/namespaces/default/configmaps/new", applyEcho)
	e.api.Handle("POST json /api/v1/namespaces/default/configmaps", applyEcho)
	e.api.Handle("POST json /apis/batch/v1/namespaces/default/jobs", applyEcho)
	e.api.Route("GET json /apis/batch/v1/namespaces/default/cronjobs/nightly", nightlyCron)
	e.api.Route("PATCH json /apis/apps/v1/namespaces/default/deployments/web", kubetest.Deployment)
	e.api.Route("PATCH json /api/v1/namespaces/default/pods/web-1", kubetest.Pod)
	e.api.Handle("DELETE json /api/v1/namespaces/default/pods/web-1", statusOK)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web/scale", webScale)
	e.api.Route("PATCH json /apis/apps/v1/namespaces/default/deployments/web/scale", webScale)
	(&evictionAPI{}).routes(e, drainPods)

	calls := []struct {
		tool string
		args map[string]any
	}{
		{"apply", map[string]any{"manifest": cmManifest("new", "1")}},
		{"create", map[string]any{"manifest": cmManifest("new", "1")}},
		{"create", map[string]any{"fromCronJob": "cronjob/nightly", "jobName": "j"}},
		{"patch", map[string]any{"resource": "deploy/web", "patch": `{"spec":{"paused":false}}`}},
		{"label", map[string]any{"resource": "pod/web-1", "changes": []string{"tier=x"}}},
		{"annotate", map[string]any{"resource": "pod/web-1", "changes": []string{"note=x"}}},
		{"delete", map[string]any{"resource": "pod/web-1"}},
		{"scale", map[string]any{"resource": "deploy/web", "replicas": 3, "currentReplicas": 2}},
		{"cordon", map[string]any{"node": "n1"}},
		{"uncordon", map[string]any{"node": "n2"}},
		{"drain", map[string]any{"node": "n1"}},
		{"rollout", map[string]any{"action": "restart", "resource": "deploy/web"}},
	}
	for _, c := range calls {
		before := len(e.api.Recorded())
		args := map[string]any{"dryRun": true}
		for k, v := range c.args {
			args[k] = v
		}
		text, isErr := e.call(t, c.tool, args)
		if isErr {
			t.Errorf("%s dry run on a read-only context: %s", c.tool, text)
			continue
		}
		sent := e.api.Recorded()[before:]
		if !slices.ContainsFunc(sent, isDryRun) {
			t.Errorf("%s dry run sent no dry-run request: %+v", c.tool, sent)
		}
		for _, r := range sent {
			// RBAC reviews persist nothing; every other write must be a dry run.
			if !isReview(r) && !isDryRun(r) {
				t.Errorf("%s sent %s %s?%s without dryRun=All: %s", c.tool, r.Method, r.Path, r.Query, r.Body)
			}
		}

		before = len(e.api.Recorded())
		if text, isErr := e.call(t, c.tool, c.args); !isErr || !strings.Contains(text, "read-only") {
			t.Errorf("%s without dryRun: %v %q", c.tool, isErr, text)
		}
		if n := len(e.api.Recorded()); n != before {
			t.Errorf("%s without dryRun recorded %d request(s) on a read-only context", c.tool, n-before)
		}
	}
}
