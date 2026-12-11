package write

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func statusOK(w http.ResponseWriter, _ *http.Request) {
	_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Success"}`))
}

func podsJSON(n int) string {
	items := make([]string, n)
	for i := range n {
		items[i] = fmt.Sprintf(`{"kind":"Pod","apiVersion":"v1","metadata":{"name":"p%d","namespace":"default"}}`, i)
	}
	return `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[` + strings.Join(items, ",") + `]}`
}

func deleteRoutes(e *env) {
	e.api.Handle("DELETE json /api/v1/namespaces/default/pods/web-1", statusOK)
	e.api.Handle("DELETE json /api/v1/namespaces/default/secrets/db", statusOK)
	e.api.Handle("DELETE json /api/v1/namespaces/scratch", statusOK)
	e.api.Route("GET json /api/v1/namespaces/scratch", `{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"scratch"}}`)
	for i := range 6 {
		e.api.Handle(fmt.Sprintf("DELETE json /api/v1/namespaces/default/pods/p%d", i), statusOK)
	}
}

func TestDelete(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	deleteRoutes(e)
	e.api.Route("GET json /api/v1/namespaces/default/configmaps", `{"kind":"ConfigMapList","apiVersion":"v1","metadata":{},"items":[]}`)
	runToolCases(t, e, "delete", []toolCase{
		{Name: "by name", Args: map[string]any{"resource": "pod web-1"}, Want: []string{`pod "web-1" deleted`}},
		{Name: "several types", Args: map[string]any{"resource": "pod/web-1 secret/db"}, Want: []string{`pod "web-1" deleted`, `secret "db" deleted`}},
		{Name: "dry run", Args: map[string]any{"resource": "po/web-1", "dryRun": true}, Want: []string{`pod "web-1" deleted (server dry run)`}},
		{Name: "selector", Args: map[string]any{"resource": "pods", "selector": "app=web"}, Want: []string{`pod "web-1" deleted`}},
		{Name: "missing deletes nothing", Args: map[string]any{"resource": "pod web-1 gone"}, WantErr: true, NotWant: []string{`pod "web-1" deleted`}, Want: []string{"dry run was rejected", `pods "gone" not found`}},
		{Name: "nothing matched", Args: map[string]any{"resource": "configmaps", "all": true}, Want: []string{"No resources found."}},
		{Name: "needs names", Args: map[string]any{"resource": "pods"}, WantErr: true, Want: []string{"selector or all"}},
		{Name: "names and selector", Args: map[string]any{"resource": "pod web-1", "selector": "a=b"}, WantErr: true},
		{Name: "bad cascade", Args: map[string]any{"resource": "pod web-1", "cascade": "sideways"}, WantErr: true, Want: []string{"cascade"}},
		{Name: "no delete verb", Args: map[string]any{"resource": "nodes.metrics.k8s.io/x"}, WantErr: true, Want: []string{"does not support delete"}},
		{Name: "unconfirmed", Args: map[string]any{"resource": "pod web-1", "confirm": false}, WantErr: true, NotWant: []string{"deleted"}, Want: []string{"Delete 1 object(s)", "confirm: true"}},
		{Name: "risky kind unconfirmed", Args: map[string]any{"resource": "ns/scratch", "confirm": false}, WantErr: true, Want: []string{`namespace "scratch"`, "every object in it", "confirm: true"}},
		{Name: "risky kind confirmed", Args: map[string]any{"resource": "ns/scratch", "confirm": true}, Want: []string{`namespace "scratch" deleted`, "Impact:", "deletes every object in it"}},
		{Name: "dry runs never ask", Args: map[string]any{"resource": "ns/scratch", "dryRun": true, "confirm": false}, Want: []string{"(server dry run)", "Impact:"}},
		{Name: "zero grace unconfirmed", Args: map[string]any{"resource": "pod web-1", "gracePeriod": 0, "confirm": false}, WantErr: true, Want: []string{"Grace period: 0"}},
		{Name: "all unconfirmed", Args: map[string]any{"resource": "pods", "all": true, "confirm": false}, WantErr: true, Want: []string{"Delete 1 object(s)"}},
		{Name: "list error", Args: map[string]any{"resource": "pods", "all": true, "namespace": "missing"}, WantErr: true},
		{Name: "unknown kind", Args: map[string]any{"resource": "gizmo/x"}, WantErr: true},
	})
}

func TestDeleteManyNeedsConfirm(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	deleteRoutes(e)
	e.api.Route("GET json /api/v1/namespaces/default/pods", podsJSON(6))
	got, isErr := e.call(t, "delete", map[string]any{"resource": "pods", "selector": "app=x", "confirm": false})
	if !isErr || !strings.Contains(got, "Delete 6 object(s)") {
		t.Fatalf("6 deletes unconfirmed = %q, %v", got, isErr)
	}
	if len(e.writes()) != 0 {
		t.Fatalf("deleted before confirmation: %+v", e.writes())
	}
	got, _ = e.call(t, "delete", map[string]any{"resource": "pods", "selector": "app=x", "confirm": true, "cascade": "foreground", "gracePeriod": 30})
	kubetest.WantContains(t, got, `pod "p5" deleted`)
	reqs := e.writes()
	if len(reqs) != 6 || !strings.Contains(reqs[0].Body, `"propagationPolicy":"Foreground"`) || !strings.Contains(reqs[0].Body, `"gracePeriodSeconds":30`) {
		t.Errorf("delete requests = %+v", reqs)
	}
}

func TestDeleteMessageOptions(t *testing.T) {
	t.Parallel()
	zero, thirty := int64(0), int64(30)
	for _, tt := range []struct {
		name   string
		policy metav1.DeletionPropagation
		grace  *int64
		want   string
	}{
		{"orphan and zero grace", metav1.DeletePropagationOrphan, &zero, "Cascade: orphan"},
		{"zero grace", metav1.DeletePropagationBackground, &zero, "Grace period: 0"},
		{"foreground", metav1.DeletePropagationForeground, nil, "Cascade: foreground"},
		{"grace", metav1.DeletePropagationBackground, &thirty, "Grace period: 30 seconds"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			pf := (&Tools{}).newPreflight(nil)
			kubetest.WantContains(t, pf.message("Delete 1 object(s)?", []string{"pod"}, deleteOptions(tt.policy, tt.grace)), tt.want)
		})
	}
	if got := deleteOptions(metav1.DeletePropagationBackground, nil); len(got) != 0 {
		t.Errorf("default options = %q", got)
	}
}

func TestMessageSortsAndCapsRefs(t *testing.T) {
	t.Parallel()
	refs := make([]string, 25)
	for i := range refs {
		refs[i] = fmt.Sprintf("pod %02d", 24-i)
	}
	got := (&Tools{}).newPreflight(nil).message("Delete 25 object(s)?", refs, nil)
	lines := strings.Split(got, "\n")
	if lines[1] != "  pod 00" || lines[20] != "  pod 19" || lines[21] != "  … and 5 more" {
		t.Errorf("refs not sorted and capped: %q", lines[:23])
	}
	if !strings.Contains(got, "Impact: nothing found") {
		t.Errorf("empty impact not stated: %s", got)
	}
}

func TestDeleteElicitation(t *testing.T) {
	t.Parallel()
	var prompted atomic.Value
	answer := func(action string) *clientOptions {
		return &clientOptions{ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
			prompted.Store(req.Params.Message)
			return &mcp.ElicitResult{Action: action}, nil
		}}
	}

	e := newEnvWithClient(t, answer("accept"))
	deleteRoutes(e)
	got, isErr := e.call(t, "delete", map[string]any{"resource": "ns/scratch"})
	if isErr {
		t.Fatalf("accepted delete failed: %s", got)
	}
	if msg, _ := prompted.Load().(string); !strings.Contains(msg, `namespace "scratch"`) {
		t.Errorf("prompt = %q", msg)
	}

	// The model's confirm flag doesn't bypass a user who can be asked.
	e = newEnvWithClient(t, answer("decline"))
	deleteRoutes(e)
	got, isErr = e.call(t, "delete", map[string]any{"resource": "ns/scratch", "confirm": true})
	if !isErr || !strings.Contains(got, "canceled by the user") {
		t.Errorf("declined delete = %q, %v", got, isErr)
	}
	if len(e.writes()) != 0 {
		t.Error("declined delete reached the API")
	}
}

func TestConfirmElicitationError(t *testing.T) {
	t.Parallel()
	e := newEnvWithClient(t, &clientOptions{ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
		return nil, errors.New("no UI")
	}})
	deleteRoutes(e)
	res, err := e.cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "delete", Arguments: map[string]any{"resource": "ns/scratch"}})
	if err == nil && !res.IsError {
		t.Error("delete went ahead though the user was never asked")
	}
	if len(e.writes()) != 0 {
		t.Error("unconfirmed delete reached the API")
	}
}

// A confirmation covers one call only.
func TestDeleteAsksEveryCall(t *testing.T) {
	t.Parallel()
	var prompts atomic.Int32
	e := newEnvWithClient(t, &clientOptions{ElicitationHandler: func(context.Context, *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
		prompts.Add(1)
		return &mcp.ElicitResult{Action: "accept"}, nil
	}})
	deleteRoutes(e)
	e.call(t, "delete", map[string]any{"resource": "ns/scratch"})
	e.call(t, "delete", map[string]any{"resource": "ns/scratch"})
	if prompts.Load() != 2 {
		t.Errorf("prompts = %d, want one per call", prompts.Load())
	}
}

const webScale = `{"kind":"Scale","apiVersion":"autoscaling/v1","metadata":{"name":"web","namespace":"default","resourceVersion":"7"},"spec":{"replicas":2}}`

func TestScale(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web/scale", webScale)
	e.api.Route("PATCH json /apis/apps/v1/namespaces/default/deployments/web/scale", webScale)
	runToolCases(t, e, "scale", []toolCase{
		{Name: "scaled", Args: map[string]any{"resource": "deploy/web", "replicas": 3}, Want: []string{"deployment.apps/web scaled\n"}},
		{Name: "dry run", Args: map[string]any{"resource": "deployment web", "replicas": 0, "dryRun": true}, Want: []string{"deployment.apps/web scaled (server dry run)"}},
		{Name: "precondition met", Args: map[string]any{"resource": "deploy/web", "replicas": 3, "currentReplicas": 2}, Want: []string{"scaled"}},
		{Name: "precondition failed", Args: map[string]any{"resource": "deploy/web", "replicas": 3, "currentReplicas": 5}, WantErr: true, Want: []string{"expected replicas to be 5, was 2"}},
		{Name: "missing", Args: map[string]any{"resource": "deploy/gone", "replicas": 1}, WantErr: true, Want: []string{`deployments "gone" not found`}},
		{Name: "precondition missing", Args: map[string]any{"resource": "deploy/gone", "replicas": 1, "currentReplicas": 1}, WantErr: true},
		{Name: "no scale subresource", Args: map[string]any{"resource": "pod/web-1", "replicas": 1}, WantErr: true, Want: []string{"no scale subresource"}},
		{Name: "needs names", Args: map[string]any{"resource": "deployments", "replicas": 1}, WantErr: true, Want: []string{"needs object names"}},
		{Name: "negative", Args: map[string]any{"resource": "deploy/web", "replicas": -1}, WantErr: true},
		{Name: "unknown kind", Args: map[string]any{"resource": "gizmo/x", "replicas": 1}, WantErr: true},
	})
}

func TestScaleRequest(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web/scale", webScale)
	e.api.Route("PATCH json /apis/apps/v1/namespaces/default/deployments/web/scale", webScale)
	e.call(t, "scale", map[string]any{"resource": "deploy/web", "replicas": 4, "currentReplicas": 2})
	reqs := e.writes()
	if len(reqs) != 1 || reqs[0].Body != `{"metadata":{"resourceVersion":"7"},"spec":{"replicas":4}}` || reqs[0].ContentType != "application/merge-patch+json" {
		t.Errorf("scale requests = %+v", reqs)
	}
}

func TestRollout(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("PATCH json /apis/apps/v1/namespaces/default/deployments/web", kubetest.Deployment)
	runToolCases(t, e, "rollout", []toolCase{
		{Name: "status", Args: map[string]any{"action": "status", "resource": "deploy/web"}, Want: []string{`Waiting for deployment "web" spec update to be observed...`}},
		{Name: "restart", Args: map[string]any{"action": "restart", "resource": "deploy/web"}, Want: []string{"deployment.apps/web restarted\n"}},
		{Name: "restart dry run", Args: map[string]any{"action": "restart", "resource": "deploy/web", "dryRun": true}, Want: []string{"restarted (server dry run)"}},
		{Name: "restart missing", Args: map[string]any{"action": "restart", "resource": "deploy/gone"}, WantErr: true, Want: []string{"not found"}},
		{Name: "status missing", Args: map[string]any{"action": "status", "resource": "deploy/gone"}, WantErr: true},
		{Name: "bad action", Args: map[string]any{"action": "explode", "resource": "deploy/web"}, WantErr: true, Want: []string{"want status, history, restart, undo, pause or resume"}},
		{Name: "bad timeout", Args: map[string]any{"action": "status", "resource": "deploy/web", "timeout": "soon"}, WantErr: true},
		{Name: "wrong kind", Args: map[string]any{"action": "status", "resource": "pod/web-1"}, WantErr: true, Want: []string{"rollout supports"}},
		{Name: "needs names", Args: map[string]any{"action": "status", "resource": "deployments"}, WantErr: true},
	})
}

func TestRolloutRestartPatch(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("PATCH json /apis/apps/v1/namespaces/default/deployments/web", kubetest.Deployment)
	e.call(t, "rollout", map[string]any{"action": "restart", "resource": "deploy/web"})
	reqs := e.writes()
	if len(reqs) != 1 || reqs[0].Body != `{"spec":{"template":{"metadata":{"annotations":{"kubectl.kubernetes.io/restartedAt":"2026-12-10T12:00:00Z"}}}}}` {
		t.Errorf("restart patch = %+v", reqs)
	}
}
