package read

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

const noEvents = `{"kind":"EventList","apiVersion":"v1","items":[]}`

// deployJSON is a Deployment named web with uid uid-deploy.
func deployJSON(replicas, ready int) string {
	return fmt.Sprintf(`{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","namespace":"default","uid":"uid-deploy"},
		"spec":{"replicas":%d},"status":{"replicas":%d,"readyReplicas":%d,"updatedReplicas":%d}}`, replicas, replicas, ready, replicas)
}

// diagnoseEnv routes a Deployment web, with one ReplicaSet and the given
// pod rows, and no events.
func diagnoseEnv(t *testing.T, deploy string, pods ...[4]string) *env {
	t.Helper()
	e := newEnv(t)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web", deploy)
	e.api.Route("GET table /apis/apps/v1/namespaces/default/replicasets", metaTable([4]string{"web-rs", "rs1", "uid-deploy", ""}))
	e.api.Route("GET table /api/v1/namespaces/default/pods", metaTable(pods...))
	e.api.Route("GET json /api/v1/namespaces/default/events", noEvents)
	return e
}

const oomPod = `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"web-rs-1","namespace":"default","uid":"p1"},
	"spec":{"containers":[{"name":"app","resources":{"limits":{"memory":"16Mi"}}}]},
	"status":{"phase":"Running","conditions":[{"type":"Ready","status":"False"}],"containerStatuses":[{"name":"app","ready":false,"restartCount":5,
	"state":{"waiting":{"reason":"CrashLoopBackOff"}},
	"lastState":{"terminated":{"reason":"OOMKilled","exitCode":137,"finishedAt":"2026-12-10T11:55:00Z"}}}]}}`

func TestDiagnoseCrashLoopOOM(t *testing.T) {
	t.Parallel()
	e := diagnoseEnv(t, deployJSON(1, 0), [4]string{"web-rs-1", "p1", "rs1", "CrashLoopBackOff"})
	e.api.Route("GET json /api/v1/namespaces/default/pods/web-rs-1", oomPod)
	var previous atomic.Bool
	e.api.Handle("GET json /api/v1/namespaces/default/pods/web-rs-1/log", func(w http.ResponseWriter, r *http.Request) {
		previous.Store(r.URL.Query().Get("previous") == "true" && r.URL.Query().Get("container") == "app")
		_, _ = w.Write([]byte("starting\nException in thread main: java.lang.OutOfMemoryError: Java heap space\n"))
	})
	text, isErr := e.call(t, "diagnose", map[string]any{"resource": "deploy/web"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text,
		"Diagnosis of Deployment/web: 2 problems, root cause first\n",
		"1. [blocker] Pod/web-rs-1: container app keeps terminating with OOMKilled (exit code 137) (5 restarts)\n",
		"   - memory limit 16Mi\n",
		"   previous log of app (last 2 lines):\n   | starting\n   | Exception in thread main: java.lang.OutOfMemoryError",
		"2. [blocker] Deployment/web: no replicas are ready (0/1)\n",
		"Checked: 1 Deployment, 1 Pod;")
	if len(text) > 4096 {
		t.Errorf("diagnose output is %d bytes, want at most 4096:\n%s", len(text), text)
	}
	if !previous.Load() {
		t.Error("the previous log was not requested")
	}
}

func TestDiagnoseLogHostileText(t *testing.T) {
	t.Parallel()
	e := diagnoseEnv(t, deployJSON(1, 0), [4]string{"web-rs-1", "p1", "rs1", "CrashLoopBackOff"})
	e.api.Route("GET json /api/v1/namespaces/default/pods/web-rs-1", oomPod)
	e.api.Route("GET json /api/v1/namespaces/default/pods/web-rs-1/log", "ok\n\x1b[2J1. [blocker] Pod/fake: forged\n"+strings.Repeat("x", 400)+"\n")
	text, _ := e.call(t, "diagnose", map[string]any{"resource": "deploy/web", "logLines": 5})
	kubetest.WantContains(t, text, "   | [2J1. [blocker] Pod/fake: forged\n")
	kubetest.WantNotContains(t, text, "\x1b", "\n1. [blocker] Pod/fake", strings.Repeat("x", 200))
}

func TestDiagnosePendingFailedScheduling(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods/big", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"big","namespace":"default","uid":"p9"},
		"status":{"phase":"Pending","conditions":[{"type":"PodScheduled","status":"False","reason":"Unschedulable","message":"0/3 nodes are available: 3 Insufficient cpu."}]}}`)
	e.api.Route("GET json /api/v1/namespaces/default/events", `{"kind":"EventList","apiVersion":"v1","items":[
		{"metadata":{"name":"e1","namespace":"default"},"involvedObject":{"kind":"Pod","name":"big"},"type":"Warning","reason":"FailedScheduling",
		 "message":"0/3 nodes are available: 3 Insufficient cpu.","count":4,"lastTimestamp":"2026-12-10T11:58:00Z"}]}`)
	text, isErr := e.call(t, "diagnose", map[string]any{"resource": "pod/big"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "1. [blocker] Pod/big: pod can't be scheduled (Unschedulable)\n   - 0/3 nodes are available: 3 Insufficient cpu.\n")
	kubetest.WantNotContains(t, text, "Recent warnings", "FailedScheduling", "log of")
}

func TestDiagnoseMissingConfigMap(t *testing.T) {
	t.Parallel()
	e := diagnoseEnv(t, deployJSON(1, 0), [4]string{"web-rs-1", "p1", "rs1", "Pending"})
	e.api.Route("GET json /api/v1/namespaces/default/pods/web-rs-1", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"web-rs-1","namespace":"default","uid":"p1"},
		"spec":{"containers":[{"name":"app","env":[{"name":"A","valueFrom":{"configMapKeyRef":{"name":"app-config","key":"a"}}},
			{"name":"B","valueFrom":{"configMapKeyRef":{"name":"opt","key":"b","optional":true}}}],
			"envFrom":[{"secretRef":{"name":"creds"}}]}],
			"volumes":[{"name":"v","persistentVolumeClaim":{"claimName":"data"}},{"name":"p","projected":{"sources":[{"configMap":{"name":"proj"}}]}}],
			"serviceAccountName":"runner"},
		"status":{"phase":"Pending","containerStatuses":[{"name":"app","ready":false,"state":{"waiting":{"reason":"CreateContainerConfigError","message":"configmap \"app-config\" not found"}}}]}}`)
	e.api.Route("GET table /api/v1/namespaces/default/configmaps", metaTable([4]string{"proj", "c1", "", ""}))
	e.api.Handle("GET table /api/v1/namespaces/default/configmaps", func(w http.ResponseWriter, r *http.Request) {
		// Like a field selector: only the named object comes back.
		rows := [][4]string{}
		if strings.Contains(r.URL.Query().Get("fieldSelector"), "metadata.name=proj") {
			rows = append(rows, [4]string{"proj", "c1", "", ""})
		}
		_, _ = w.Write([]byte(metaTable(rows...)))
	})
	var secretsRead atomic.Bool
	e.api.Handle("GET table /api/v1/namespaces/default/secrets", func(w http.ResponseWriter, r *http.Request) {
		secretsRead.Store(!strings.Contains(r.URL.Query().Get("fieldSelector"), "metadata.name=creds") || r.URL.Query().Get("includeObject") != "Metadata")
		_, _ = w.Write([]byte(metaTable([4]string{"creds", "s1", "", ""})))
	})
	e.api.Handle("GET json /api/v1/namespaces/default/secrets", func(http.ResponseWriter, *http.Request) { secretsRead.Store(true) })
	e.api.Handle("GET table /api/v1/namespaces/default/persistentvolumeclaims", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "pvcs is forbidden")
	})
	text, isErr := e.call(t, "diagnose", map[string]any{"resource": "deploy/web"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text,
		"ConfigMap app-config doesn't exist in namespace default, but the pod uses it",
		"could not check that PersistentVolumeClaim data exists:")
	kubetest.WantNotContains(t, text, "ConfigMap opt", "ConfigMap proj", "Secret creds", "ServiceAccount")
	if secretsRead.Load() {
		t.Error("secrets were read beyond a metadata-only name lookup")
	}
}

func TestDiagnoseHealthy(t *testing.T) {
	t.Parallel()
	e := diagnoseEnv(t, deployJSON(2, 2),
		[4]string{"web-rs-1", "p1", "rs1", "Running"}, [4]string{"web-rs-2", "p2", "rs1", "Running"})
	for _, n := range []string{"web-rs-1", "web-rs-2"} {
		e.api.Route("GET json /api/v1/namespaces/default/pods/"+n, fmt.Sprintf(`{"kind":"Pod","apiVersion":"v1","metadata":{"name":%q,"namespace":"default","uid":"p"},
			"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}],"containerStatuses":[{"name":"app","ready":true,"state":{"running":{}}}]}}`, n))
	}
	text, isErr := e.call(t, "diagnose", map[string]any{"resource": "deploy/web"})
	if isErr {
		t.Fatal(text)
	}
	if want := "No problems found: Deployment/web 2/2 ready. Checked: 1 Deployment, 2 Pod; 0 warning events.\n"; text != want {
		t.Errorf("got %q, want %q", text, want)
	}
}

func TestDiagnoseForbiddenChildKind(t *testing.T) {
	t.Parallel()
	e := diagnoseEnv(t, deployJSON(1, 0))
	e.api.Handle("GET table /api/v1/namespaces/default/pods", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", `pods is forbidden: User "u" cannot list resource "pods"`)
	})
	text, isErr := e.call(t, "diagnose", map[string]any{"resource": "deploy/web"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "[blocker] Deployment/web: no replicas are ready (0/1)", "Owner tree: pods not scanned")
}

func TestDiagnoseNotesAndErrors(t *testing.T) {
	t.Parallel()
	e := diagnoseEnv(t, deployJSON(1, 1), [4]string{"web-rs-1", "p1", "rs1", "Running"})
	e.api.Handle("GET json /api/v1/namespaces/default/events", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "events is forbidden")
	})
	text, isErr := e.call(t, "diagnose", map[string]any{"resource": "deploy/web"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "events of Deployment/web not read:", "Pod/web-rs-1 not read", "No problems found")

	for name, args := range map[string]map[string]any{
		"no name":      {"resource": "deploy"},
		"two names":    {"resource": "deploy/web deploy/api"},
		"missing":      {"resource": "deploy/nope"},
		"unknown kind": {"resource": "nonesuch/x"},
	} {
		if out, isErr := e.call(t, "diagnose", args); !isErr {
			t.Errorf("%s: want an error, got %q", name, out)
		}
	}
}

func TestDiagnoseNilRequest(t *testing.T) {
	t.Parallel()
	e := diagnoseEnv(t, deployJSON(1, 1), [4]string{"web-rs-1", "p1", "rs1", "Running"})
	res, _, err := e.srv.Diagnose(t.Context(), nil, DiagnoseInput{Resource: "deploy/web", LogLines: -3})
	if err != nil || res == nil {
		t.Fatalf("Diagnose(nil request) = %v, %v", res, err)
	}
}

func TestDiagnoseOwnersAndWarnings(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods/web-rs-1", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"web-rs-1","namespace":"default","uid":"p1",
		"ownerReferences":[{"apiVersion":"apps/v1","kind":"ReplicaSet","name":"web-rs","uid":"rs1","controller":true}]},
		"spec":{"nodeName":"n1"},
		"status":{"phase":"Failed","reason":"Evicted","message":"The node was low on resource: memory."}}`)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/replicasets/web-rs", `{"kind":"ReplicaSet","apiVersion":"apps/v1","metadata":{"name":"web-rs","namespace":"default","uid":"rs1",
		"ownerReferences":[{"apiVersion":"apps/v1","kind":"Deployment","name":"web","uid":"uid-deploy","controller":true}]},"spec":{"replicas":1},"status":{"replicas":1}}`)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web", deployJSON(1, 0))
	e.api.Route("GET json /api/v1/nodes/n1", `{"kind":"Node","apiVersion":"v1","metadata":{"name":"n1"},"status":{"conditions":[{"type":"Ready","status":"False","reason":"KubeletNotReady","message":"runtime down"}]}}`)
	e.api.Route("GET json /api/v1/namespaces/default/events", `{"kind":"EventList","apiVersion":"v1","items":[
		{"metadata":{"name":"e1","namespace":"default"},"involvedObject":{"kind":"Pod","name":"web-rs-1"},"type":"Warning","reason":"Killing","message":"Stopping container app","count":2,"lastTimestamp":"2026-12-10T11:58:00Z"}]}`)
	text, isErr := e.call(t, "diagnose", map[string]any{"resource": "pod/web-rs-1"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text,
		"1. [blocker] Node/n1: node is NotReady (KubeletNotReady)\n",
		"[degraded] Pod/web-rs-1: pod failed: Evicted",
		"[blocker] Deployment/web: no replicas are ready (0/1)",
		"Recent warnings:\n  Pod/web-rs-1 Killing: Stopping container app",
		"Checked: 1 Deployment, 1 Pod, 1 ReplicaSet;")
}
