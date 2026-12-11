package write

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

func nodeJSON(name string, unschedulable bool) string {
	return fmt.Sprintf(`{"kind":"Node","apiVersion":"v1","metadata":{"name":%q},"spec":{"unschedulable":%t}}`, name, unschedulable)
}

func nodeRoutes(e *env) {
	e.api.Route("GET json /api/v1/nodes/n1", nodeJSON("n1", false))
	e.api.Route("GET json /api/v1/nodes/n2", nodeJSON("n2", true))
	e.api.Route("PATCH json /api/v1/nodes/n1", nodeJSON("n1", true))
	e.api.Route("PATCH json /api/v1/nodes/n2", nodeJSON("n2", false))
	e.api.Route("GET json /api/v1/nodes", `{"kind":"NodeList","apiVersion":"v1","metadata":{},"items":[`+nodeJSON("n1", false)+`,`+nodeJSON("n2", true)+`]}`)
}

func TestCordonUncordon(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	nodeRoutes(e)
	runToolCases(t, e, "cordon", []toolCase{
		{Name: "one", Args: map[string]any{"node": "n1"}, Want: []string{"node/n1 cordoned\n"}},
		{Name: "several", Args: map[string]any{"node": "n1, n2"}, Want: []string{"node/n1 cordoned", "node/n2 already cordoned"}},
		{Name: "selector", Args: map[string]any{"selector": "pool=a", "dryRun": true}, Want: []string{"node/n1 cordoned (server dry run)", "node/n2 already cordoned"}},
		{Name: "missing cordons nothing", Args: map[string]any{"node": "n1 gone"}, WantErr: true, NotWant: []string{"node/n1 cordoned"}, Want: []string{"nothing was cordoned", `nodes "gone" not found`}},
		{Name: "neither", Args: map[string]any{}, WantErr: true, Want: []string{"node names or a selector"}},
		{Name: "both", Args: map[string]any{"node": "n1", "selector": "a=b"}, WantErr: true},
		{Name: "bad context", Args: map[string]any{"node": "n1", "context": "bare"}, WantErr: true},
	})
	runToolCases(t, e, "uncordon", []toolCase{
		{Name: "one", Args: map[string]any{"node": "n2"}, Want: []string{"node/n2 uncordoned"}},
		{Name: "already", Args: map[string]any{"node": "n1"}, Want: []string{"node/n1 already uncordoned"}},
	})
}

func TestCordonSelectorEdges(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/nodes", `{"kind":"NodeList","apiVersion":"v1","metadata":{},"items":[]}`)
	if text, _ := e.call(t, "cordon", map[string]any{"selector": "pool=z"}); !strings.Contains(text, "No nodes match pool=z") {
		t.Errorf("no match: %s", text)
	}
	e.api.Handle("GET json /api/v1/nodes", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "nodes is forbidden")
	})
	if text, isErr := e.call(t, "cordon", map[string]any{"selector": "pool=z"}); !isErr || !strings.Contains(text, "forbidden") {
		t.Errorf("forbidden: %v %s", isErr, text)
	}
}

// drainPods is the pod list of node n1 for drain tests.
const drainPods = `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[
	{"kind":"Pod","metadata":{"name":"web-1","namespace":"default","uid":"u1","ownerReferences":[{"kind":"ReplicaSet","name":"web-x","uid":"r","controller":true}]},"status":{"phase":"Running"}},
	{"kind":"Pod","metadata":{"name":"agent","namespace":"kube-system","uid":"u2","ownerReferences":[{"kind":"DaemonSet","name":"agent","uid":"d","controller":true}]},"status":{"phase":"Running"}},
	{"kind":"Pod","metadata":{"name":"kube-apiserver-n1","namespace":"kube-system","uid":"u3","annotations":{"kubernetes.io/config.mirror":"x"}},"status":{"phase":"Running"}},
	{"kind":"Pod","metadata":{"name":"done","namespace":"default","uid":"u4"},"status":{"phase":"Succeeded"}}
]}`

// evictionAPI serves evictions: pod web-1's first refusals are a PDB's,
// and once accepted the pod is gone.
type evictionAPI struct {
	mu       sync.Mutex
	refusals int
	evicted  map[string]bool
	bodies   []string
	gets     atomic.Int32
}

func (a *evictionAPI) routes(e *env, pods string) {
	a.evicted = map[string]bool{}
	nodeRoutes(e)
	e.api.Route("GET json /api/v1/pods", pods)
	for _, p := range []string{"default/web-1", "default/done", "default/bare", "default/scratch"} {
		ns, name, _ := strings.Cut(p, "/")
		e.api.Handle("POST json /api/v1/namespaces/"+ns+"/pods/"+name+"/eviction", func(w http.ResponseWriter, r *http.Request) {
			a.mu.Lock()
			defer a.mu.Unlock()
			body, _ := io.ReadAll(r.Body)
			a.bodies = append(a.bodies, string(body))
			if name == "web-1" && a.refusals > 0 {
				a.refusals--
				kubetest.WriteStatus(w, http.StatusTooManyRequests, "TooManyRequests", "Cannot evict pod as it would violate the pod's disruption budget.")
				return
			}
			a.evicted[name] = true
			_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Success"}`)
		})
		e.api.Handle("DELETE json /api/v1/namespaces/"+ns+"/pods/"+name, func(w http.ResponseWriter, _ *http.Request) {
			a.mu.Lock()
			a.evicted[name] = true
			a.mu.Unlock()
			statusOK(w, nil)
		})
		e.api.Handle("GET json /api/v1/namespaces/"+ns+"/pods/"+name, func(w http.ResponseWriter, _ *http.Request) {
			a.gets.Add(1)
			a.mu.Lock()
			gone := a.evicted[name]
			a.mu.Unlock()
			if gone {
				kubetest.WriteStatus(w, http.StatusNotFound, "NotFound", "pods \""+name+"\" not found")
				return
			}
			fmt.Fprintf(w, `{"kind":"Pod","apiVersion":"v1","metadata":{"name":%q,"namespace":%q,"uid":"u1"}}`, name, ns)
		})
	}
}

func TestDrain(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	a := &evictionAPI{refusals: 2}
	a.routes(e, drainPods)
	text, isErr := e.call(t, "drain", map[string]any{"node": "n1", "confirm": true, "gracePeriod": 5})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "node/n1 cordoned", "Skipping pod kube-system/agent: managed by DaemonSet agent",
		"Skipping pod kube-system/kube-apiserver-n1: mirror pod", "pod default/web-1 evicted", "pod default/done evicted", "node/n1 drained\n")
	a.mu.Lock()
	defer a.mu.Unlock()
	if !strings.Contains(a.bodies[0], `"kind":"Eviction"`) || !strings.Contains(a.bodies[0], `"gracePeriodSeconds":5`) || !strings.Contains(a.bodies[0], `"uid":"u`) {
		t.Errorf("eviction body = %s", a.bodies[0])
	}
}

func TestDrainTimesOutOnPDB(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	a := &evictionAPI{refusals: 1 << 20}
	a.routes(e, drainPods)
	text, isErr := e.call(t, "drain", map[string]any{"node": "n1", "confirm": true, "timeout": "30ms"})
	if !isErr {
		t.Fatalf("PDB-blocked drain not an error: %s", text)
	}
	kubetest.WantContains(t, text, "timed out after 30ms with 1 pod(s) left", "default/web-1: Cannot evict pod as it would violate the pod's disruption budget.", "stays cordoned")
}

func TestDrainBlockers(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	a := &evictionAPI{}
	a.routes(e, `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[
		{"kind":"Pod","metadata":{"name":"bare","namespace":"default","uid":"u1"},"status":{"phase":"Running"}},
		{"kind":"Pod","metadata":{"name":"scratch","namespace":"default","uid":"u1","ownerReferences":[{"kind":"ReplicaSet","name":"x","uid":"r","controller":true}]},
		 "spec":{"volumes":[{"name":"tmp","emptyDir":{}}]},"status":{"phase":"Running"}},
		{"kind":"Pod","metadata":{"name":"agent","namespace":"kube-system","uid":"u2","ownerReferences":[{"kind":"DaemonSet","name":"agent","uid":"d","controller":true}]},"status":{"phase":"Running"}}]}`)
	text, isErr := e.call(t, "drain", map[string]any{"node": "n1", "ignoreDaemonsets": false})
	if !isErr {
		t.Fatalf("blocked drain not an error: %s", text)
	}
	kubetest.WantContains(t, text, "Cannot drain: nothing was changed; no pod was evicted",
		"pod default/bare has no controller (set force", "pod default/scratch uses emptyDir volumes (set deleteEmptydirData",
		"pod kube-system/agent is managed by DaemonSet agent (set ignoreDaemonsets")
	kubetest.WantNotContains(t, text, "stays cordoned")
	if len(a.bodies) != 0 {
		t.Errorf("blocked drain evicted: %v", a.bodies)
	}

	text, isErr = e.call(t, "drain", map[string]any{"node": "n1", "force": true, "deleteEmptydirData": true, "disableEviction": true, "confirm": true})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "pod default/bare deleted", "pod default/scratch deleted", "Skipping pod kube-system/agent", "node/n1 drained")
}

func TestDrainDryRunAndConfirm(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	a := &evictionAPI{}
	a.routes(e, drainPods)
	text, isErr := e.call(t, "drain", map[string]any{"node": "n1", "confirm": false})
	if !isErr {
		t.Errorf("unconfirmed drain: %s", text)
	}
	kubetest.WantContains(t, text, "Drain node n1 in context kind-test, evicting 2 pod(s)?\n  default/done\n  default/web-1\n", "Impact:")
	if len(e.writes()) != 0 {
		t.Fatalf("unconfirmed drain changed the cluster: %+v", e.writes())
	}
	if len(e.dryRuns()) == 0 {
		t.Error("unconfirmed drain never dry-ran the cordon and evictions")
	}
	text, isErr = e.call(t, "drain", map[string]any{"node": "n1", "dryRun": true})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "node/n1 cordoned (server dry run)", "pod default/web-1 evicted (server dry run)", "node/n1 drained (server dry run)")
	if a.gets.Load() != 0 {
		t.Error("dry run waited for pods")
	}
	if !strings.Contains(a.bodies[0], `"dryRun":["All"]`) {
		t.Errorf("dry-run eviction body = %s", a.bodies[0])
	}
}

func TestDrainEdges(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	a := &evictionAPI{}
	a.routes(e, `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[]}`)
	e.api.Route("GET json /api/v1/nodes/n3", nodeJSON("n3", true))
	runToolCases(t, e, "drain", []toolCase{
		{Name: "empty node", Args: map[string]any{"node": "n3"}, Want: []string{"node/n3 already cordoned", "node/n3 drained (no pods to evict)"}},
		{Name: "no node", Args: map[string]any{"node": ""}, WantErr: true, Want: []string{"node is required"}},
		{Name: "missing node", Args: map[string]any{"node": "gone"}, WantErr: true, Want: []string{"not found"}},
		{Name: "bad timeout", Args: map[string]any{"node": "n1", "timeout": "later"}, WantErr: true},
		{Name: "bad context", Args: map[string]any{"node": "n1", "context": "bare"}, WantErr: true},
	})
}

func TestDrainEvictionErrors(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	nodeRoutes(e)
	e.api.Route("GET json /api/v1/pods", `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[
		{"kind":"Pod","metadata":{"name":"locked","namespace":"default","uid":"u1","ownerReferences":[{"kind":"ReplicaSet","name":"x","uid":"r","controller":true}]},"status":{"phase":"Running"}},
		{"kind":"Pod","metadata":{"name":"vanished","namespace":"default","uid":"u2","ownerReferences":[{"kind":"ReplicaSet","name":"x","uid":"r","controller":true}]},"status":{"phase":"Running"}},
		{"kind":"Pod","metadata":{"name":"replaced","namespace":"default","uid":"u3","ownerReferences":[{"kind":"ReplicaSet","name":"x","uid":"r","controller":true}]},"status":{"phase":"Running"}}]}`)
	// The dry run passes; the real eviction is refused.
	e.api.Handle("POST json /api/v1/namespaces/default/pods/locked/eviction", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("dryRun") != "" {
			statusOK(w, r)
			return
		}
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "evictions are forbidden")
	})
	e.api.Handle("POST json /api/v1/namespaces/default/pods/replaced/eviction", statusOK)
	e.api.Route("GET json /api/v1/namespaces/default/pods/replaced", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"replaced","uid":"new"}}`)
	text, isErr := e.call(t, "drain", map[string]any{"node": "n1", "confirm": true})
	if !isErr {
		t.Fatalf("eviction error not an error: %s", text)
	}
	kubetest.WantContains(t, text, "Error: pod default/locked:", "forbidden", "pod default/vanished evicted", "pod default/replaced evicted")
	kubetest.WantNotContains(t, text, "node/n1 drained")
}

func TestDrainPodListFails(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	nodeRoutes(e)
	e.api.Handle("GET json /api/v1/pods", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "pods is forbidden")
	})
	if text, isErr := e.call(t, "drain", map[string]any{"node": "n1"}); !isErr || !strings.Contains(text, "pods on node n1") {
		t.Errorf("pod list error: %v %s", isErr, text)
	}
}
