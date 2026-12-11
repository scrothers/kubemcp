package read

import (
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

func TestDescribe(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	runToolCases(t, e, "describe", []toolCase{
		{Name: "pod", Args: map[string]any{"resource": "pod web-1"}, Want: []string{
			"Name:         web-1", "Namespace:    default", "Kind:         Pod (v1)",
			"Labels:       app=web", "Annotations:  team=a", "Controlled By: ReplicaSet/web-abc",
			"Created:      2026-12-10T11:00:00Z (60m ago)",
			"nodeName: node-a", "phase: Running", "podIP: 10.0.0.5",
			"Containers:", "Image:", "nginx:1.27", "Waiting: CrashLoopBackOff: back-off 5m0s",
			"Last State:", "Terminated: Error (exit 1, finished 2m ago)", "Restarts:", "12",
			"Conditions:", "ContainersNotReady", "Events:", "BackOff",
			"TYPE  ", " AGE ",
		}, NotWant: []string{"last-applied", "managedFields", "KUBE."}},
		{Name: "failed list is a problem", Args: map[string]any{"resource": "pods,nodes.metrics.k8s.io"}, Want: []string{"Name:         web-1", "Error: "}},
		{Name: "init containers and running", Args: map[string]any{"resource": "pod/multi"}, Want: []string{
			"Init Containers:", "Terminated: Completed (exit 0", "Running (started 58m ago)", "sidecar:", "State:", "<unknown>",
		}},
		{Name: "deployment", Args: map[string]any{"resource": "deploy/web"}, Want: []string{
			"Kind:         Deployment (apps/v1)", "Spec:", "replicas: 2", "selector: {1 fields}", "template: {1 fields}",
			"Status:", "readyReplicas: 1", "MinimumReplicasUnavailable", "Labels:       <none>",
		}},
		{Name: "secret sizes only", Args: map[string]any{"resource": "secret/db"}, Want: []string{"Data:", "password: 7 bytes"}, NotWant: []string{"aHVudGVyMg"}},
		{Name: "list", Args: map[string]any{"resource": "pods"}, Want: []string{"Name:         web-1"}},
		{Name: "partial", Args: map[string]any{"resource": "pods web-1 gone"}, Want: []string{"web-1", `Error: pods "gone" not found`}},
		{Name: "all missing", Args: map[string]any{"resource": "pod/gone"}, WantErr: true, Want: []string{"not found"}},
		{Name: "none", Args: map[string]any{"resource": "widgets"}, Want: []string{"No resources found."}},
		{Name: "list error", Args: map[string]any{"resource": "nodes.metrics.k8s.io"}, WantErr: true},
		{Name: "bad args", Args: map[string]any{"resource": ""}, WantErr: true},
	})
}

func TestDescribeCapsObjects(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	items := make([]string, 0, maxDescribed+3)
	for i := range maxDescribed + 3 {
		items = append(items, `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"p`+string(rune('a'+i))+`","namespace":"default"}}`)
	}
	e.api.Route("GET json /api/v1/namespaces/default/pods", `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[`+strings.Join(items, ",")+`]}`)
	got, _ := e.call(t, "describe", map[string]any{"resource": "pods"})
	kubetest.WantContains(t, got, "… 3 more not shown")
}

// logHandler echoes the request's container and query so tests can check
// both routing and parameters.
func logHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain")
	q := r.URL.Query()
	_, _ = io.WriteString(w, "line1 c="+q.Get("container")+"\nline2 "+url.Values{
		"tailLines": q["tailLines"], "sinceSeconds": q["sinceSeconds"], "previous": q["previous"], "timestamps": q["timestamps"],
	}.Encode())
}

func TestLogs(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/pods/web-1/log", logHandler)
	e.api.Handle("GET json /api/v1/namespaces/default/pods/multi/log", logHandler)
	runToolCases(t, e, "logs", []toolCase{
		{Name: "pod name", Args: map[string]any{"resource": "web-1"}, Want: []string{"line1 c=web\n", "tailLines=200"}, NotWant: []string{"[pod/"}},
		{Name: "pod slash", Args: map[string]any{"resource": "pod/web-1", "tail": -1, "since": "90s", "previous": true, "timestamps": true}, Want: []string{"sinceSeconds=90", "previous=true", "timestamps=true"}, NotWant: []string{"tailLines"}},
		{Name: "workload", Args: map[string]any{"resource": "deploy/web"}, Want: []string{"line1 c=web"}},
		{Name: "selector", Args: map[string]any{"selector": "app=web"}, Want: []string{"line1 c=web"}},
		{Name: "explicit container", Args: map[string]any{"resource": "multi", "container": "sidecar"}, Want: []string{"c=sidecar"}},
		{Name: "all containers prefixed", Args: map[string]any{"resource": "multi", "allContainers": true}, Want: []string{"[pod/multi/init] line1 c=init", "[pod/multi/app] line1", "[pod/multi/sidecar] line2"}},
		{Name: "several containers need a choice", Args: map[string]any{"resource": "multi"}, WantErr: true, Want: []string{"several containers", "init app sidecar"}},
		{Name: "unknown container", Args: map[string]any{"resource": "web-1", "container": "nope"}, WantErr: true, Want: []string{`container "nope" not found`}},
		{Name: "too many streams", Args: map[string]any{"resource": "multi", "allContainers": true, "maxLogRequests": 2}, WantErr: true, Want: []string{"exceed maxLogRequests=2"}},
		{Name: "both resource and selector", Args: map[string]any{"resource": "web-1", "selector": "a=b"}, WantErr: true},
		{Name: "neither", Args: map[string]any{}, WantErr: true, Want: []string{"required"}},
		{Name: "bad since", Args: map[string]any{"resource": "web-1", "since": "soon"}, WantErr: true, Want: []string{"since"}},
		{Name: "missing pod", Args: map[string]any{"resource": "gone"}, WantErr: true, Want: []string{`pods "gone" not found`}},
		{Name: "unknown kind", Args: map[string]any{"resource": "gizmo/x"}, WantErr: true},
		{Name: "no pods served", Args: map[string]any{"resource": "web-1", "context": "bare"}, WantErr: true, Want: []string{"pods are not served"}},
		{Name: "unknown context", Args: map[string]any{"resource": "web-1", "context": "nope"}, WantErr: true},
	})
}

func TestLogsEdgeCases(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods/defaulted", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"defaulted","namespace":"default",
		"annotations":{"kubectl.kubernetes.io/default-container":"app"}},"spec":{"containers":[{"name":"app"},{"name":"side"}]}}`)
	e.api.Handle("GET json /api/v1/namespaces/default/pods/defaulted/log", logHandler)
	got, isErr := e.call(t, "logs", map[string]any{"resource": "defaulted"})
	if isErr {
		t.Fatalf("default-container annotation ignored: %s", got)
	}
	kubetest.WantContains(t, got, "c=app")

	// A log fetch failure is reported inline.
	got, _ = e.call(t, "logs", map[string]any{"resource": "web-1"})
	kubetest.WantContains(t, got, "Error: pod/web-1/web")

	// Workloads without a selector, and selectors matching nothing.
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/bare", `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"bare","namespace":"default"},"spec":{}}`)
	got, isErr = e.call(t, "logs", map[string]any{"resource": "deploy/bare"})
	if !isErr || !strings.Contains(got, "no pod selector") {
		t.Errorf("selectorless workload = %q, %v", got, isErr)
	}
	e.api.Route("GET json /api/v1/namespaces/default/pods", `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[]}`)
	got, isErr = e.call(t, "logs", map[string]any{"selector": "app=none"})
	if !isErr || !strings.Contains(got, "no pods match") {
		t.Errorf("empty selector = %q, %v", got, isErr)
	}
	got, isErr = e.call(t, "logs", map[string]any{"resource": "deploy/web"})
	if !isErr || !strings.Contains(got, "has no pods") {
		t.Errorf("podless workload = %q, %v", got, isErr)
	}
}

func TestWorkloadSelectorServiceForm(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/pods/web-1/log", logHandler)
	e.api.Route("GET json /api/v1/namespaces/default/pods", `{"kind":"PodList","apiVersion":"v1","metadata":{},"items":[`+kubetest.Pod+`,`+strings.Replace(kubetest.Pod, `"web-1"`, `"web-2"`, 1)+`]}`)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/svcform", `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"svcform","namespace":"default"},"spec":{"selector":{"app":"web"}}}`)
	got, isErr := e.call(t, "logs", map[string]any{"resource": "deploy/svcform"})
	if isErr {
		t.Fatalf("map selector: %s", got)
	}
	kubetest.WantContains(t, got, "Found 2 pods, using pod/web-1", "line1 c=web")
}

func TestDescribeShowsURI(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	got, _ := e.call(t, "describe", map[string]any{"resource": "deploy/web"})
	kubetest.WantContains(t, got, "URI:", "k8s://kind-test/apis/apps/v1/namespaces/default/deployments/web\n")
}

func TestDescribeEphemeralContainers(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods/dbg", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"dbg","namespace":"default"},
		"spec":{"containers":[{"name":"app","image":"app:1"}],"ephemeralContainers":[{"name":"debugger-abcde","image":"busybox:1.37"}]},
		"status":{"phase":"Running","ephemeralContainerStatuses":[{"name":"debugger-abcde","state":{"running":{}}}]}}`)
	text, isErr := e.call(t, "describe", map[string]any{"resource": "pod/dbg"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "Ephemeral Containers:\n  debugger-abcde:", "busybox:1.37")
}

func TestLogsEphemeralContainer(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods/dbg", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"dbg","namespace":"default"},
		"spec":{"containers":[{"name":"app"}],"ephemeralContainers":[{"name":"debugger-abcde"}]}}`)
	e.api.Handle("GET json /api/v1/namespaces/default/pods/dbg/log", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "from "+r.URL.Query().Get("container")+"\n")
	})
	if text, _ := e.call(t, "logs", map[string]any{"resource": "pod/dbg"}); !strings.Contains(text, "from app") {
		t.Errorf("default container with a debugger present: %s", text)
	}
	if text, _ := e.call(t, "logs", map[string]any{"resource": "pod/dbg", "container": "debugger-abcde"}); !strings.Contains(text, "from debugger-abcde") {
		t.Errorf("ephemeral container logs: %s", text)
	}
	if text, _ := e.call(t, "logs", map[string]any{"resource": "pod/dbg", "container": "nope"}); !strings.Contains(text, "[app debugger-abcde]") {
		t.Errorf("unknown container: %s", text)
	}
}

// TestLogsKeepPartialStream checks that a log stream that breaks midway
// still returns the lines that arrived, with a note.
func TestLogsKeepPartialStream(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/pods/web-1/log", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "4096") // promise more than is sent
		_, _ = io.WriteString(w, "first line\n")
	})
	text, isErr := e.call(t, "logs", map[string]any{"resource": "web-1"})
	if isErr || !strings.Contains(text, "first line") || !strings.Contains(text, "log stream ended early") {
		t.Errorf("logs = %q (isErr %v)", text, isErr)
	}
}
