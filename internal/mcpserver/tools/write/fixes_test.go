package write

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// patched reports whether the API saw a mutating request on path.
func patched(e *env, method, pathPart string) bool {
	for _, r := range e.writes() {
		if r.Method == method && strings.Contains(r.Path, pathPart) {
			return true
		}
	}
	return false
}

func TestDrainLeavesNodeAloneUntilConfirmed(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	a := &evictionAPI{}
	a.routes(e, drainPods)
	if _, isErr := e.call(t, "drain", map[string]any{"node": "n1", "confirm": false}); !isErr {
		t.Fatal("unconfirmed drain succeeded")
	}
	if patched(e, "PATCH", "/nodes/n1") {
		t.Error("unconfirmed drain cordoned the node")
	}
	if _, isErr := e.call(t, "drain", map[string]any{"node": "n1", "confirm": true}); isErr {
		t.Fatal("confirmed drain failed")
	}
	if !patched(e, "PATCH", "/nodes/n1") {
		t.Error("confirmed drain never cordoned the node")
	}
}

func TestDrainBlockersLeaveNodeUncordoned(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	a := &evictionAPI{}
	a.routes(e, `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[
		{"kind":"Pod","metadata":{"name":"bare","namespace":"default","uid":"u1"},"status":{"phase":"Running"}}]}`)
	text, isErr := e.call(t, "drain", map[string]any{"node": "n1"})
	if !isErr {
		t.Fatalf("blocked drain not an error: %s", text)
	}
	kubetest.WantContains(t, text, "nothing was changed")
	kubetest.WantNotContains(t, text, "stays cordoned")
	if patched(e, "PATCH", "/nodes/n1") {
		t.Error("blocked drain cordoned the node")
	}
}

func TestDrainPromptNamesRiskyOptions(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	a := &evictionAPI{}
	a.routes(e, drainPods)
	plain, _ := e.call(t, "drain", map[string]any{"node": "n1", "confirm": false})
	risky, isErr := e.call(t, "drain", map[string]any{"node": "n1", "disableEviction": true, "force": true, "deleteEmptydirData": true, "gracePeriod": 0, "confirm": false})
	if !isErr {
		t.Fatalf("unconfirmed risky drain succeeded: %s", risky)
	}
	kubetest.WantContains(t, risky, "bypassing PodDisruptionBudgets", "force:", "deleteEmptydirData:", "gracePeriod: 0 seconds")
	kubetest.WantNotContains(t, plain, "bypassing")
	if plain == risky {
		t.Error("prompt is the same with riskier options")
	}
}

func TestDrainTerminatingPodsAreWaitedFor(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	a := &evictionAPI{}
	a.routes(e, `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[
		{"kind":"Pod","metadata":{"name":"bare","namespace":"default","uid":"u1","deletionTimestamp":"2026-12-10T12:00:00Z",
		 "ownerReferences":[{"kind":"ReplicaSet","name":"x","uid":"r","controller":true}]},"status":{"phase":"Running"}}]}`)
	a.evicted["bare"] = true // it is gone by the first look
	text, isErr := e.call(t, "drain", map[string]any{"node": "n1", "confirm": true})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "pod default/bare was already terminating", "node/n1 drained")
	a.mu.Lock()
	defer a.mu.Unlock()
	if len(a.bodies) != 0 {
		t.Errorf("a terminating pod was evicted again: %v", a.bodies)
	}
}

func TestDrainCanceledReportsInterruption(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	a := &evictionAPI{refusals: 1 << 20}
	a.routes(e, drainPods)
	b, err := e.srv.Clusters.Backend(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	podKind, err := kube.ServedPods(b)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	pod := unstructured.Unstructured{Object: map[string]any{}}
	pod.SetNamespace("default")
	pod.SetName("web-1")
	pod.SetUID("u1")
	pending := []*drainPod{{obj: pod}}
	var out strings.Builder
	res, _, err := e.srv.evictAll(ctx, nil, kube.Query{Backend: b, Kind: podKind}, pending, drainInput{Node: "n1"}, time.Minute, &out)
	if err == nil || !strings.Contains(err.Error(), "drain interrupted") || !strings.Contains(err.Error(), "stays cordoned") {
		t.Fatalf("canceled drain = %v, %v", res, err)
	}
	if strings.Contains(err.Error(), "Error: pod") {
		t.Errorf("canceled drain blamed a pod: %v", err)
	}
}

func TestDrainEvictsInParallelInOrder(t *testing.T) {
	t.Parallel()
	var items []string
	for i := 20; i > 0; i-- {
		items = append(items, `{"kind":"Pod","metadata":{"name":"p`+strconv.Itoa(i)+`","namespace":"default","uid":"u","ownerReferences":[{"kind":"ReplicaSet","name":"x","uid":"r","controller":true}]},"status":{"phase":"Running"}}`)
	}
	e := newEnv(t, fastPoll)
	nodeRoutes(e)
	e.api.Route("GET json /api/v1/pods", `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[`+strings.Join(items, ",")+`]}`)
	var inflight, peak atomic.Int32
	var mu sync.Mutex
	gone := map[string]bool{}
	for i := 1; i <= 20; i++ {
		name := "p" + strconv.Itoa(i)
		e.api.Handle("POST json /api/v1/namespaces/default/pods/"+name+"/eviction", func(w http.ResponseWriter, _ *http.Request) {
			n := inflight.Add(1)
			for {
				p := peak.Load()
				if n <= p || peak.CompareAndSwap(p, n) {
					break
				}
			}
			time.Sleep(5 * time.Millisecond)
			inflight.Add(-1)
			mu.Lock()
			gone[name] = true
			mu.Unlock()
			statusOK(w, nil)
		})
		e.api.Handle("GET json /api/v1/namespaces/default/pods/"+name, func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			done := gone[name]
			mu.Unlock()
			if done {
				kubetest.WriteStatus(w, 404, "NotFound", "pods \""+name+"\" not found")
				return
			}
			_, _ = w.Write([]byte(`{"kind":"Pod","apiVersion":"v1","metadata":{"name":"` + name + `","namespace":"default","uid":"u"}}`))
		})
	}
	text, isErr := e.call(t, "drain", map[string]any{"node": "n1", "confirm": true})
	if isErr {
		t.Fatal(text)
	}
	if p := peak.Load(); p < 2 || p > drainParallelism {
		t.Errorf("peak concurrent evictions = %d, want 2..%d", p, drainParallelism)
	}
	if strings.Index(text, "pod default/p1 evicted") > strings.Index(text, "pod default/p2 evicted") {
		t.Errorf("pods not reported in ref order:\n%s", text)
	}
}

func TestDeletePromptNamesOptions(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	deleteRoutes(e)
	text, isErr := e.call(t, "delete", map[string]any{"resource": "pod web-1", "gracePeriod": 0, "cascade": "orphan", "confirm": false})
	if !isErr {
		t.Fatalf("unconfirmed delete succeeded: %s", text)
	}
	kubetest.WantContains(t, text, "Cascade: orphan", "Grace period: 0")
}

func TestDebugSysadminPromptNamesPayload(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	d := &debugPod{state: `{"running":{}}`}
	d.routes(e)
	text, isErr := e.call(t, "debug", map[string]any{"resource": "dbg", "profile": "sysadmin", "image": "evil:1", "command": []string{"sh", "-c", "rm -rf /host"}, "confirm": false})
	if !isErr {
		t.Fatalf("unconfirmed sysadmin debug succeeded: %s", text)
	}
	kubetest.WantContains(t, text, "evil:1", "rm -rf /host", "container ")
	if d.patches.Load() != 0 {
		t.Error("unconfirmed sysadmin debug patched the pod")
	}
}

func TestPatchValidatesBeforeWriting(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods/web-1", kubetest.Pod)
	e.api.Route("PATCH json /api/v1/namespaces/default/pods/web-1", kubetest.Pod)
	got, isErr := e.call(t, "patch", map[string]any{"resource": "pod/web-1 nodes.metrics.k8s.io/x", "patch": `{"metadata":{"labels":{"a":"b"}}}`})
	if !isErr || !strings.Contains(got, "does not support patch") {
		t.Errorf("patch with an unpatchable target = %q, %v", got, isErr)
	}
	if patched(e, "PATCH", "/pods/web-1") {
		t.Error("an earlier target was patched before the later one was rejected")
	}
	got, isErr = e.call(t, "patch", map[string]any{"resource": "pod/web-1", "patch": "  "})
	if !isErr || !strings.Contains(got, "patch is required") || strings.Contains(got, "%!w") {
		t.Errorf("empty patch = %q, %v", got, isErr)
	}
}

func TestPortForwardListHeader(t *testing.T) {
	t.Parallel()
	e, _ := newForwardEnv(t)
	e.call(t, "port_forward", map[string]any{"resource": "web-1", "ports": []string{"8080:80"}})
	got, _ := e.call(t, "port_forward", map[string]any{"action": "list"})
	kubetest.WantContains(t, got, "AGE")
	kubetest.WantNotContains(t, got, "KUBE.AGE")
}

func TestPortForwardEndedForwardsFreeSlots(t *testing.T) {
	t.Parallel()
	e, f := newForwardEnv(t)
	f.die = make(chan struct{})
	for range maxForwards {
		if got, isErr := e.call(t, "port_forward", map[string]any{"resource": "web-1", "ports": []string{":80"}}); isErr {
			t.Fatalf("start: %s", got)
		}
	}
	close(f.die)
	deadline := time.Now().Add(2 * time.Second)
	for {
		got, isErr := e.call(t, "port_forward", map[string]any{"resource": "web-1", "ports": []string{":80"}})
		if !isErr {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dead forwards still count toward the cap: %s", got)
		}
		time.Sleep(time.Millisecond)
	}
	// A failed forward is listed once, then forgotten.
	got, _ := e.call(t, "port_forward", map[string]any{"action": "list"})
	if !strings.Contains(got, "pf-") {
		t.Errorf("list after start = %q", got)
	}
}

func TestPortForwardConcurrentStartsRespectCap(t *testing.T) {
	t.Parallel()
	e, _ := newForwardEnv(t)
	var ok atomic.Int32
	var wg sync.WaitGroup
	for range maxForwards + 10 {
		wg.Go(func() {
			if _, isErr := e.call(t, "port_forward", map[string]any{"resource": "web-1", "ports": []string{":80"}}); !isErr {
				ok.Add(1)
			}
		})
	}
	wg.Wait()
	if ok.Load() != maxForwards {
		t.Errorf("%d concurrent starts succeeded, want exactly %d", ok.Load(), maxForwards)
	}
}

func TestRolloutRestartRefusesPausedDeployment(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web",
		strings.Replace(kubetest.Deployment, `"spec": {`, `"spec": {"paused": true,`, 1))
	e.api.Route("PATCH json /apis/apps/v1/namespaces/default/deployments/web", kubetest.Deployment)
	got, isErr := e.call(t, "rollout", map[string]any{"action": "restart", "resource": "deploy/web"})
	if !isErr || !strings.Contains(got, "can't restart paused deployment") {
		t.Errorf("restart of paused deployment = %q, %v", got, isErr)
	}
	if patched(e, "PATCH", "/deployments/web") {
		t.Error("a paused deployment was patched")
	}
}

func TestDefaultJobName(t *testing.T) {
	t.Parallel()
	if got := defaultJobName("nightly", 1765454400); got != "nightly-manual-1765454400" {
		t.Errorf("short name = %q", got)
	}
	long := strings.Repeat("a", 52) + "-tail"
	got := defaultJobName(long, 1765454400)
	if len(got) > maxJobNameLen || !strings.HasSuffix(got, "-manual-1765454400") {
		t.Errorf("long name = %q (%d chars)", got, len(got))
	}
	if got := defaultJobName(strings.Repeat("a", 44)+"-"+strings.Repeat("b", 30), 1765454400); strings.Contains(got, "--") {
		t.Errorf("truncation left a dangling dash: %q", got)
	}
}

func TestLabelRejectsSetAndRemoveOfOneKey(t *testing.T) {
	t.Parallel()
	for _, changes := range [][]string{{"a=1", "a-"}, {"a-", "a=1"}} {
		if _, err := parseChanges(changes, labelsField); err == nil || !strings.Contains(err.Error(), "both set and removed") {
			t.Errorf("parseChanges(%v) = %v", changes, err)
		}
	}
}
