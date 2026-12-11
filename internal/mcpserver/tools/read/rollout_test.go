package read

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/registry"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestRolloutReadOnly(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	tool := e.tools(t)["rollout"]
	if tool == nil || !tool.Annotations.ReadOnlyHint || strings.Contains(tool.Description, "restart") {
		t.Fatalf("read-only rollout tool = %+v", tool)
	}
	got, isErr := e.call(t, "rollout", map[string]any{"action": "restart", "resource": "deploy/web"})
	if !isErr || !strings.Contains(got, "--allow-write") {
		t.Errorf("restart without write = %q, %v", got, isErr)
	}
}

func TestRolloutWaits(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.srv.Poll = time.Millisecond
	var calls atomic.Int32
	e.api.Handle("GET json /apis/apps/v1/namespaces/default/deployments/web", func(w http.ResponseWriter, _ *http.Request) {
		updated := min(calls.Add(1), 2)
		fmt.Fprintf(w, `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","generation":1},"spec":{"replicas":2},
			"status":{"observedGeneration":1,"replicas":2,"updatedReplicas":%d,"availableReplicas":%d}}`, updated, updated)
	})
	got, isErr := e.call(t, "rollout", map[string]any{"action": "status", "resource": "deploy/web", "timeout": "5s"})
	if isErr || !strings.Contains(got, `deployment "web" successfully rolled out`) {
		t.Errorf("waited status = %q, %v", got, isErr)
	}
	if calls.Load() < 2 {
		t.Error("status didn't poll")
	}
}

func obj(js string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	if err := u.UnmarshalJSON([]byte(js)); err != nil {
		panic(err)
	}
	return u
}

func TestRolloutStatus(t *testing.T) {
	t.Parallel()
	deploy := kubetest.K("apps", "v1", "Deployment", "deployments", true)
	sts := kubetest.K("apps", "v1", "StatefulSet", "statefulsets", true)
	ds := kubetest.K("apps", "v1", "DaemonSet", "daemonsets", true)
	const hdr = `"apiVersion":"apps/v1","metadata":{"name":"x"}`
	tests := []struct {
		name    string
		obj     string
		want    string
		done    bool
		wantErr bool
	}{
		{name: "deploy updating", obj: `{"kind":"Deployment",` + hdr + `,"spec":{"replicas":3},"status":{"updatedReplicas":1}}`, want: "1 out of 3 new replicas have been updated"},
		{name: "deploy default replicas", obj: `{"kind":"Deployment",` + hdr + `,"status":{}}`, want: "0 out of 1 new replicas"},
		{name: "deploy old pending", obj: `{"kind":"Deployment",` + hdr + `,"spec":{"replicas":2},"status":{"replicas":3,"updatedReplicas":2}}`, want: "1 old replicas are pending termination"},
		{name: "deploy unavailable", obj: `{"kind":"Deployment",` + hdr + `,"spec":{"replicas":2},"status":{"replicas":2,"updatedReplicas":2,"availableReplicas":1}}`, want: "1 of 2 updated replicas are available"},
		{name: "deploy done", obj: `{"kind":"Deployment",` + hdr + `,"spec":{"replicas":2},"status":{"replicas":2,"updatedReplicas":2,"availableReplicas":2}}`, want: `deployment "x" successfully rolled out`, done: true},
		{name: "deploy deadline", obj: `{"kind":"Deployment",` + hdr + `,"status":{"conditions":[{"type":"Progressing","reason":"ProgressDeadlineExceeded"}]}}`, wantErr: true},
		{name: "sts on delete", obj: `{"kind":"StatefulSet",` + hdr + `,"spec":{"updateStrategy":{"type":"OnDelete"}}}`, wantErr: true},
		{name: "sts not ready", obj: `{"kind":"StatefulSet",` + hdr + `,"spec":{"replicas":3},"status":{"readyReplicas":1}}`, want: "Waiting for 2 pods to be ready"},
		{name: "sts partition pending", obj: `{"kind":"StatefulSet",` + hdr + `,"spec":{"replicas":3,"updateStrategy":{"rollingUpdate":{"partition":1}}},"status":{"readyReplicas":3,"updatedReplicas":1}}`, want: "1 out of 2 new pods"},
		{name: "sts partition done", obj: `{"kind":"StatefulSet",` + hdr + `,"spec":{"replicas":3,"updateStrategy":{"rollingUpdate":{"partition":1}}},"status":{"readyReplicas":3,"updatedReplicas":2}}`, want: "partitioned roll out complete", done: true},
		{name: "sts revision", obj: `{"kind":"StatefulSet",` + hdr + `,"status":{"readyReplicas":1,"updatedReplicas":0,"currentRevision":"a","updateRevision":"b"}}`, want: "at revision b"},
		{name: "sts done", obj: `{"kind":"StatefulSet",` + hdr + `,"status":{"readyReplicas":1,"currentReplicas":1,"currentRevision":"a","updateRevision":"a"}}`, want: "rolling update complete 1 pods at revision a", done: true},
		{name: "ds on delete", obj: `{"kind":"DaemonSet",` + hdr + `,"spec":{"updateStrategy":{"type":"OnDelete"}}}`, wantErr: true},
		{name: "ds updating", obj: `{"kind":"DaemonSet",` + hdr + `,"status":{"desiredNumberScheduled":3,"updatedNumberScheduled":1}}`, want: "1 out of 3 new pods"},
		{name: "ds unavailable", obj: `{"kind":"DaemonSet",` + hdr + `,"status":{"desiredNumberScheduled":3,"updatedNumberScheduled":3,"numberAvailable":2}}`, want: "2 of 3 updated pods are available"},
		{name: "ds done", obj: `{"kind":"DaemonSet",` + hdr + `,"status":{"desiredNumberScheduled":3,"updatedNumberScheduled":3,"numberAvailable":3}}`, want: `daemon set "x" successfully rolled out`, done: true},
	}
	kinds := map[string]registry.Kind{"Deployment": deploy, "StatefulSet": sts, "DaemonSet": ds}
	for _, tt := range tests {
		o := obj(tt.obj)
		msg, done, err := rolloutStatus(kinds[o.GetKind()], o)
		if (err != nil) != tt.wantErr || done != tt.done || !strings.Contains(msg, tt.want) {
			t.Errorf("%s: = %q, %v, %v", tt.name, msg, done, err)
		}
	}
}

func TestRolloutStatusSharesOneTimeout(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.srv.Poll = 10 * time.Millisecond
	for _, name := range []string{"web", "web2"} {
		e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/"+name, `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"`+name+`","generation":1},"spec":{"replicas":2},
			"status":{"observedGeneration":1,"replicas":2,"updatedReplicas":1}}`)
	}
	start := time.Now()
	got, _ := e.call(t, "rollout", map[string]any{"action": "status", "resource": "deploy web web2", "timeout": "400ms"})
	if elapsed := time.Since(start); elapsed > 700*time.Millisecond {
		t.Errorf("two stuck targets took %v for a 400ms timeout", elapsed)
	}
	kubetest.WantContains(t, got, `"web"`, `"web2"`)
}

func TestRolloutRetriesTransientErrors(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.srv.Poll = time.Millisecond
	var calls atomic.Int32
	e.api.Handle("GET json /apis/apps/v1/namespaces/default/deployments/web", func(w http.ResponseWriter, _ *http.Request) {
		n := calls.Add(1)
		if n == 2 {
			kubetest.WriteStatus(w, http.StatusTooManyRequests, "TooManyRequests", "slow down")
			return
		}
		updated := min(n, 3) - 1
		fmt.Fprintf(w, `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","generation":1},"spec":{"replicas":2},
			"status":{"observedGeneration":1,"replicas":2,"updatedReplicas":%d,"availableReplicas":%d}}`, updated, updated)
	})
	got, isErr := e.call(t, "rollout", map[string]any{"action": "status", "resource": "deploy/web", "timeout": "5s"})
	if isErr || !strings.Contains(got, `successfully rolled out`) {
		t.Errorf("status = %q, %v after %d calls", got, isErr, calls.Load())
	}
}

func TestRolloutHistory(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	kubetest.RolloutRoutes(e.api)
	runToolCases(t, e, "rollout", []toolCase{
		{Name: "deployment", Args: map[string]any{"action": "history", "resource": "deploy/app"},
			Want:    []string{"deployment.apps/app\n", "REVISION", "CHANGE-CAUSE", "IMAGES", "1            first", "app=app:1", "2 (current)", "<none>"},
			NotWant: []string{"stray", "app:7"}},
		{Name: "deployment revision", Args: map[string]any{"action": "history", "resource": "deploy/app", "revision": 1},
			Want:    []string{"deployment.apps/app with revision #1", "Change cause: first", "Pod Template:", "image: app:1"},
			NotWant: []string{"pod-template-hash"}},
		{Name: "statefulset", Args: map[string]any{"action": "history", "resource": "statefulset/db"},
			Want: []string{"statefulset.apps/db", "1 ", "2 (current)", "db=db:2"}},
		{Name: "statefulset revision", Args: map[string]any{"action": "history", "resource": "statefulset/db", "revision": 1},
			Want: []string{"image: db:1"}, NotWant: []string{"$patch"}},
		{Name: "missing revision", Args: map[string]any{"action": "history", "resource": "deploy/app", "revision": 9},
			WantErr: true, Want: []string{"revision 9 not found; history has 1, 2"}},
		{Name: "missing workload", Args: map[string]any{"action": "history", "resource": "deploy/gone"}, WantErr: true, Want: []string{"not found"}},
		{Name: "no history", Args: map[string]any{"action": "history", "resource": "daemonset/agent"}, WantErr: true},
		{Name: "bad action", Args: map[string]any{"action": "explode", "resource": "deploy/app"}, WantErr: true, Want: []string{"history, restart, undo"}},
	})
	for _, action := range []string{"undo", "pause", "resume"} {
		if got, isErr := e.call(t, "rollout", map[string]any{"action": action, "resource": "deploy/app"}); !isErr || !strings.Contains(got, "--allow-write") {
			t.Errorf("%s without write = %q", action, got)
		}
	}
}

func TestRolloutHistoryEdges(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/daemonsets/agent", `{"kind":"DaemonSet","apiVersion":"apps/v1",
		"metadata":{"name":"agent","namespace":"default","uid":"uid-agent"},"spec":{"selector":{"matchLabels":{"app":"agent"}}}}`)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/controllerrevisions", `{"kind":"ControllerRevisionList","apiVersion":"apps/v1","metadata":{},"items":[
		{"kind":"ControllerRevision","metadata":{"name":"agent-1","ownerReferences":[{"uid":"uid-agent","controller":true}]},"revision":1,"data":{}},
		{"kind":"ControllerRevision","metadata":{"name":"agent-3","ownerReferences":[{"uid":"uid-agent","controller":true}]},"revision":3,"data":{}}]}`)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/daemonsets/bad", `{"kind":"DaemonSet","apiVersion":"apps/v1",
		"metadata":{"name":"bad","namespace":"default"},"spec":{"selector":{"matchExpressions":[{"key":"a","operator":"Sideways"}]}}}`)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/daemonsets/lonely", `{"kind":"DaemonSet","apiVersion":"apps/v1",
		"metadata":{"name":"lonely","namespace":"default","uid":"uid-lonely"},"spec":{"selector":{"matchLabels":{"app":"x"}}}}`)
	runToolCases(t, e, "rollout", []toolCase{
		{Name: "daemonset newest is current", Args: map[string]any{"action": "history", "resource": "daemonset/agent"}, Want: []string{"3 (current)"}},
		{Name: "bad selector", Args: map[string]any{"action": "history", "resource": "daemonset/bad"}, WantErr: true, Want: []string{"spec.selector"}},
		{Name: "no history", Args: map[string]any{"action": "history", "resource": "daemonset/lonely"}, Want: []string{"no rollout history found"}},
	})
}

func TestRolloutHistorySkipsUnnumberedReplicaSets(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	kubetest.RolloutRoutes(e.api)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/replicasets", `{"kind":"ReplicaSetList","apiVersion":"apps/v1","metadata":{},"items":[
		{"kind":"ReplicaSet","metadata":{"name":"app-bare","ownerReferences":[{"uid":"uid-app","controller":true}]},"spec":{"template":{"spec":{"containers":[{"name":"app","image":"app:0"}]}}}},
		{"kind":"ReplicaSet","metadata":{"name":"app-h1","annotations":{"deployment.kubernetes.io/revision":"1"},"ownerReferences":[{"uid":"uid-app","controller":true}]},"spec":{"template":{"spec":{"containers":[{"name":"app","image":"app:1"}]}}}},
		{"kind":"ReplicaSet","metadata":{"name":"app-h2","annotations":{"deployment.kubernetes.io/revision":"2"},"ownerReferences":[{"uid":"uid-app","controller":true}]},"spec":{"template":{"spec":{"containers":[{"name":"app","image":"app:2"}]}}}}]}`)
	got, isErr := e.call(t, "rollout", map[string]any{"action": "history", "resource": "deploy/app"})
	if isErr {
		t.Fatal(got)
	}
	kubetest.WantContains(t, got, "app=app:1", "2 (current)", "1 objects without a revision number were skipped.")
	kubetest.WantNotContains(t, got, "app:0")

	h := history{revs: []Revision{{Number: 1}, {Number: 2}}}
	if r, err := FindRevision(h.revs, 0); err != nil || r.Number != 1 {
		t.Errorf("previous = %v, %v; want 1", r.Number, err)
	}
	if got := (history{capped: true}).notes(); len(got) != 1 || !strings.Contains(got[0], "older revisions may be missing") {
		t.Errorf("capped notes = %q", got)
	}
}

func TestFindRevision(t *testing.T) {
	t.Parallel()
	revs := []Revision{{Number: 1}, {Number: 4}, {Number: 5}}
	if r, err := FindRevision(revs, 0); err != nil || r.Number != 4 {
		t.Errorf("previous = %v, %v", r.Number, err)
	}
	if r, err := FindRevision(revs, 1); err != nil || r.Number != 1 {
		t.Errorf("1 = %v, %v", r.Number, err)
	}
	if _, err := FindRevision(revs[:1], 0); err == nil || !strings.Contains(err.Error(), "no previous revision") {
		t.Errorf("single = %v", err)
	}
	if _, err := FindRevision(nil, 3); err == nil || !strings.Contains(err.Error(), "history has none") {
		t.Errorf("empty = %v", err)
	}
}
