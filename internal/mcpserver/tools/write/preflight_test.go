package write

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/registry"
)

// extraKinds adds the kinds the preflight looks up to the default test
// cluster's catalog.
func extraKinds(b *tools.Base) {
	be, err := b.Clusters.Lookup("kind-test")
	if err != nil {
		panic(err)
	}
	cat := be.Catalog.(*kubetest.FakeCatalog)
	kinds := append(kubetest.TestKinds(),
		kubetest.K("autoscaling", "v2", "HorizontalPodAutoscaler", "horizontalpodautoscalers", true),
		kubetest.K("policy", "v1", "PodDisruptionBudget", "poddisruptionbudgets", true),
		kubetest.K("", "v1", "PersistentVolume", "persistentvolumes", false),
	)
	cat.SetSnapshot(registry.NewSnapshot(2, kinds...))
}

// prompts records every confirmation the user is asked, and answers it.
type prompts struct {
	mu     sync.Mutex
	action string
	msgs   []string
}

func (p *prompts) options() *clientOptions {
	return &clientOptions{ElicitationHandler: func(_ context.Context, req *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.msgs = append(p.msgs, req.Params.Message)
		return &mcp.ElicitResult{Action: p.action}, nil
	}}
}

func (p *prompts) all() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.msgs...)
}

const webDeployment = `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","namespace":"default"},"spec":{"replicas":2}}`

func scaleRoutes(e *env) {
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web", webDeployment)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web/scale", webScale)
	e.api.Route("PATCH json /apis/apps/v1/namespaces/default/deployments/web/scale", webScale)
}

func TestRBACDeniedIsAnErrorBeforeAnyPrompt(t *testing.T) {
	t.Parallel()
	p := &prompts{action: "accept"}
	e := newEnvWithClient(t, p.options())
	scaleRoutes(e)
	e.api.Handle(accessReviewPath, denyVerb("patch"))
	text, isErr := e.call(t, "scale", map[string]any{"resource": "deploy/web", "replicas": 3, "confirm": false})
	if !isErr {
		t.Fatalf("denied scale succeeded: %s", text)
	}
	kubetest.WantContains(t, text, "may not patch", "RBAC: no rule allows it", "nothing was changed")
	if len(p.all()) != 0 || len(e.writes()) != 0 || len(e.dryRuns()) != 0 {
		t.Errorf("denied write prompted %v, wrote %+v, dry-ran %+v", p.all(), e.writes(), e.dryRuns())
	}
}

func TestDryRunRejectionIsAnErrorBeforeAnyPrompt(t *testing.T) {
	t.Parallel()
	p := &prompts{action: "accept"}
	e := newEnvWithClient(t, p.options())
	e.api.Route("GET json /api/v1/namespaces/default/configmaps/web", cmLive("web", "0"))
	e.api.Handle("PATCH json /api/v1/namespaces/default/configmaps/web", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("dryRun") == "All" {
			kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "admission webhook policy.example.com denied the request")
			return
		}
		_, _ = w.Write([]byte(cmLive("web", "1")))
	})
	text, isErr := e.call(t, "patch", map[string]any{"resource": "cm/web", "patch": `{"data":{"a":"1"}}`, "confirm": false})
	if !isErr {
		t.Fatalf("rejected patch succeeded: %s", text)
	}
	kubetest.WantContains(t, text, "dry run was rejected", "policy.example.com")
	if len(p.all()) != 0 || len(e.writes()) != 0 {
		t.Errorf("rejected write prompted %v, wrote %+v", p.all(), e.writes())
	}
}

func TestDeclineWritesNothing(t *testing.T) {
	t.Parallel()
	p := &prompts{action: "decline"}
	e := newEnvWithClient(t, p.options())
	scaleRoutes(e)
	text, isErr := e.call(t, "scale", map[string]any{"resource": "deploy/web", "replicas": 3, "confirm": true})
	if !isErr {
		t.Fatalf("declined scale succeeded: %s", text)
	}
	if len(p.all()) != 1 || len(e.writes()) != 0 {
		t.Errorf("prompts %v, writes %+v", p.all(), e.writes())
	}
}

func TestPreflightMessageIsDeterministic(t *testing.T) {
	t.Parallel()
	p := &prompts{action: "accept"}
	e := newEnvWithClient(t, p.options())
	deleteRoutes(e)
	e.api.Route("GET json /api/v1/namespaces/default/pods", podsJSON(30))
	for i := range 30 {
		e.api.Handle(fmt.Sprintf("DELETE json /api/v1/namespaces/default/pods/p%d", i), statusOK)
	}
	for range 2 {
		if text, isErr := e.call(t, "delete", map[string]any{"resource": "pods", "all": true}); isErr {
			t.Fatal(text)
		}
	}
	msgs := p.all()
	if len(msgs) != 2 || msgs[0] != msgs[1] {
		t.Fatalf("messages differ or are missing:\n%q", msgs)
	}
	kubetest.WantContains(t, msgs[0], "Delete 30 object(s)", "and 10 more")
}

func TestScaleMessageNamesHPAOverride(t *testing.T) {
	t.Parallel()
	p := &prompts{action: "accept"}
	e := newEnvWithClient(t, p.options(), extraKinds)
	scaleRoutes(e)
	e.api.Route("PATCH json /apis/apps/v1/namespaces/default/deployments/web/scale", strings.Replace(webScale, `"replicas":2`, `"replicas":5`, 1))
	e.api.Route("GET json /apis/autoscaling/v2/namespaces/default/horizontalpodautoscalers", `{"kind":"HorizontalPodAutoscalerList","apiVersion":"autoscaling/v2","metadata":{},"items":[
		{"kind":"HorizontalPodAutoscaler","apiVersion":"autoscaling/v2","metadata":{"name":"web-hpa","namespace":"default"},"spec":{"minReplicas":2,"maxReplicas":9,"scaleTargetRef":{"apiVersion":"apps/v1","kind":"Deployment","name":"web"}}}]}`)
	if text, isErr := e.call(t, "scale", map[string]any{"resource": "deploy/web", "replicas": 5}); isErr {
		t.Fatal(text)
	}
	msgs := p.all()
	if len(msgs) != 1 {
		t.Fatalf("prompts = %v", msgs)
	}
	kubetest.WantContains(t, msgs[0], "HorizontalPodAutoscaler web-hpa (2 to 9 replicas)", "override a replica change")
}

func TestDrainMessageNamesPDB(t *testing.T) {
	t.Parallel()
	p := &prompts{action: "accept"}
	e := newEnvWithClient(t, p.options(), extraKinds, fastPoll)
	a := &evictionAPI{}
	a.routes(e, `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[
		{"kind":"Pod","metadata":{"name":"web-1","namespace":"default","uid":"u1","labels":{"app":"web"},"ownerReferences":[{"kind":"ReplicaSet","name":"web-x","uid":"r","controller":true}]},"status":{"phase":"Running"}}]}`)
	e.api.Route("GET json /apis/policy/v1/namespaces/default/poddisruptionbudgets", `{"kind":"PodDisruptionBudgetList","apiVersion":"policy/v1","metadata":{},"items":[
		{"kind":"PodDisruptionBudget","apiVersion":"policy/v1","metadata":{"name":"web-pdb","namespace":"default"},"spec":{"selector":{"matchLabels":{"app":"web"}}},"status":{"disruptionsAllowed":0}}]}`)
	if text, isErr := e.call(t, "drain", map[string]any{"node": "n1"}); isErr {
		t.Fatal(text)
	}
	msgs := p.all()
	if len(msgs) != 1 {
		t.Fatalf("prompts = %v", msgs)
	}
	kubetest.WantContains(t, msgs[0], "risk: PodDisruptionBudget default/web-pdb allows 0 disruptions")
}

func TestDeleteMessageNamesGitOpsManager(t *testing.T) {
	t.Parallel()
	p := &prompts{action: "accept"}
	e := newEnvWithClient(t, p.options())
	e.api.Route("GET json /api/v1/namespaces/default/configmaps/cfg", `{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"cfg","namespace":"default",
		"managedFields":[{"manager":"argocd-controller","operation":"Apply","apiVersion":"v1"}]}}`)
	e.api.Handle("DELETE json /api/v1/namespaces/default/configmaps/cfg", statusOK)
	if text, isErr := e.call(t, "delete", map[string]any{"resource": "cm/cfg"}); isErr {
		t.Fatal(text)
	}
	msgs := p.all()
	if len(msgs) != 1 {
		t.Fatalf("prompts = %v", msgs)
	}
	kubetest.WantContains(t, msgs[0], "warn: managed by Argo CD")
}

func TestDeleteMessageWarnsPVCReclaimDelete(t *testing.T) {
	t.Parallel()
	p := &prompts{action: "accept"}
	e := newEnvWithClient(t, p.options(), extraKinds)
	e.api.Route("GET json /api/v1/namespaces/default/persistentvolumeclaims/data", `{"kind":"PersistentVolumeClaim","apiVersion":"v1","metadata":{"name":"data","namespace":"default"},"spec":{"volumeName":"pv-1"}}`)
	e.api.Route("GET json /api/v1/persistentvolumes/pv-1", `{"kind":"PersistentVolume","apiVersion":"v1","metadata":{"name":"pv-1"},"spec":{"persistentVolumeReclaimPolicy":"Delete"}}`)
	e.api.Handle("DELETE json /api/v1/namespaces/default/persistentvolumeclaims/data", statusOK)
	if text, isErr := e.call(t, "delete", map[string]any{"resource": "persistentvolumeclaims/data"}); isErr {
		t.Fatal(text)
	}
	msgs := p.all()
	if len(msgs) != 1 {
		t.Fatalf("prompts = %v", msgs)
	}
	kubetest.WantContains(t, msgs[0], "risk: PersistentVolume pv-1 has reclaimPolicy Delete")
}
