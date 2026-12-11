package read

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

func newWaitEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	e.srv.Poll = time.Millisecond
	return e
}

func TestWait(t *testing.T) {
	t.Parallel()
	e := newWaitEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/pods/broken", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusInternalServerError, "InternalError", "etcd unhappy")
	})
	short := "20ms"
	runToolCases(t, e, "wait", []toolCase{
		{Name: "condition false", Args: map[string]any{"resource": "pod/web-1", "for": "condition=Ready=false"}, Want: []string{"pod/web-1 condition met"}},
		{Name: "condition case-insensitive", Args: map[string]any{"resource": "pod/web-1", "for": "condition=ready=FALSE"}, Want: []string{"condition met"}},
		{Name: "condition timeout", Args: map[string]any{"resource": "pod/web-1", "for": "condition=Ready", "timeout": short}, WantErr: true, Want: []string{"Error: pod/web-1: timed out waiting for the condition"}},
		{Name: "jsonpath value", Args: map[string]any{"resource": "pod/web-1", "for": "jsonpath={.status.phase}=Running"}, Want: []string{"condition met"}},
		{Name: "jsonpath exists", Args: map[string]any{"resource": "pod/web-1", "for": "jsonpath={.status.podIP}"}, Want: []string{"condition met"}},
		{Name: "jsonpath list", Args: map[string]any{"resource": "pod/web-1", "for": "jsonpath={.status.containerStatuses[*].restartCount}=12"}, Want: []string{"condition met"}},
		{Name: "jsonpath missing", Args: map[string]any{"resource": "pod/web-1", "for": "jsonpath={.status.nope}", "timeout": short}, WantErr: true},
		{Name: "create met", Args: map[string]any{"resource": "pod/web-1", "for": "create"}, Want: []string{"pod/web-1 created"}},
		{Name: "delete of missing", Args: map[string]any{"resource": "pod/gone", "for": "delete"}, Want: []string{"pod/gone deleted"}},
		{Name: "delete timeout", Args: map[string]any{"resource": "pod/web-1", "for": "delete", "timeout": short}, WantErr: true},
		{Name: "condition on missing times out", Args: map[string]any{"resource": "pod/gone", "for": "condition=Ready", "timeout": short}, WantErr: true},
		{Name: "selector", Args: map[string]any{"resource": "pods", "selector": "app=web", "for": "jsonpath={.status.phase}=Running"}, Want: []string{"pod/web-1 condition met"}},
		{Name: "create needs names", Args: map[string]any{"resource": "pods", "all": true, "for": "create"}, WantErr: true, Want: []string{"needs object names"}},
		{Name: "bad for", Args: map[string]any{"resource": "pod/web-1", "for": "ready"}, WantErr: true, Want: []string{"want delete, create"}},
		{Name: "empty condition", Args: map[string]any{"resource": "pod/web-1", "for": "condition="}, WantErr: true},
		{Name: "bad jsonpath", Args: map[string]any{"resource": "pod/web-1", "for": "jsonpath=.status"}, WantErr: true, Want: []string{"{EXPR}"}},
		{Name: "unparsable jsonpath", Args: map[string]any{"resource": "pod/web-1", "for": "jsonpath={.status[}"}, WantErr: true},
		{Name: "bad timeout", Args: map[string]any{"resource": "pod/web-1", "for": "create", "timeout": "soon"}, WantErr: true},
		{Name: "server error", Args: map[string]any{"resource": "pod/broken", "for": "create", "timeout": "50ms"}, WantErr: true, Want: []string{"Error: pod/broken", "timed out", "last error"}},
		{Name: "nothing selected", Args: map[string]any{"resource": "widgets", "all": true, "for": "delete"}, WantErr: true, Want: []string{"no matching resources"}},
		{Name: "unknown kind", Args: map[string]any{"resource": "gizmo/x", "for": "create"}, WantErr: true},
	})
}

func TestWaitPolls(t *testing.T) {
	t.Parallel()
	e := newWaitEnv(t)
	var calls atomic.Int32
	e.api.Handle("GET json /apis/apps/v1/namespaces/default/deployments/web", func(w http.ResponseWriter, _ *http.Request) {
		n := calls.Add(1)
		switch {
		case n >= 4:
			kubetest.WriteStatus(w, http.StatusNotFound, "NotFound", "gone")
		case n >= 2:
			fmt.Fprint(w, `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","uid":"new","generation":2},
				"status":{"conditions":[{"type":"Available","status":"True","observedGeneration":2}]}}`)
		default:
			fmt.Fprint(w, `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","uid":"old","generation":2},
				"status":{"conditions":[{"type":"Available","status":"True","observedGeneration":1}]}}`)
		}
	})
	got, isErr := e.call(t, "wait", map[string]any{"resource": "deploy/web", "for": "condition=Available", "timeout": "5s"})
	if isErr || calls.Load() < 2 {
		t.Fatalf("stale-generation condition counted as met: %q after %d polls", got, calls.Load())
	}
	kubetest.WantContains(t, got, "deployment.apps/web condition met")
}

func TestWaitDeleteByUID(t *testing.T) {
	t.Parallel()
	e := newWaitEnv(t)
	var calls atomic.Int32
	e.api.Handle("GET json /apis/apps/v1/namespaces/default/deployments/web", func(w http.ResponseWriter, _ *http.Request) {
		uid := "old"
		if calls.Add(1) > 2 {
			uid = "recreated"
		}
		fmt.Fprintf(w, `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","uid":%q}}`, uid)
	})
	got, isErr := e.call(t, "wait", map[string]any{"resource": "deploy/web", "for": "delete", "timeout": "5s"})
	if isErr {
		t.Fatalf("recreated object not counted as deleted: %s", got)
	}
	kubetest.WantContains(t, got, "deployment.apps/web deleted")
}

func TestWaitRetriesTransientErrors(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.srv.Poll = time.Millisecond
	var calls atomic.Int32
	e.api.Handle("GET json /api/v1/namespaces/default/pods/flaky", func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) <= 2 {
			kubetest.WriteStatus(w, http.StatusServiceUnavailable, "ServiceUnavailable", "etcd leader changed")
			return
		}
		_, _ = io.WriteString(w, `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"flaky","namespace":"default","uid":"u1"}}`)
	})
	got, isErr := e.call(t, "wait", map[string]any{"resource": "pod/flaky", "for": "create", "timeout": "5s"})
	if isErr || calls.Load() < 3 {
		t.Errorf("after %d calls: %s", calls.Load(), got)
	}

	// An answer, like forbidden, still ends the wait at once.
	e.api.Handle("GET json /api/v1/namespaces/default/pods/secret", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "no")
	})
	start := time.Now()
	if _, isErr := e.call(t, "wait", map[string]any{"resource": "pod/secret", "for": "create", "timeout": "5s"}); !isErr || time.Since(start) > 2*time.Second {
		t.Errorf("forbidden: isErr %v after %v", isErr, time.Since(start))
	}
}

func TestWaitTargetsShareTheDeadline(t *testing.T) {
	t.Parallel()
	e := newWaitEnv(t)
	var calls atomic.Int32
	e.api.Handle("GET json /api/v1/namespaces/default/pods/late", func(w http.ResponseWriter, _ *http.Request) {
		status := "False"
		if calls.Add(1) >= 3 {
			status = "True"
		}
		fmt.Fprintf(w, `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"late","namespace":"default","uid":"u"},"status":{"conditions":[{"type":"Ready","status":%q}]}}`, status)
	})
	// web-1 never becomes Ready, but must not use up the time late needs.
	got, isErr := e.call(t, "wait", map[string]any{"resource": "pods web-1 late", "for": "condition=Ready", "timeout": "2s"})
	if !isErr {
		t.Fatalf("a target that never settled was not reported: %s", got)
	}
	kubetest.WantContains(t, got, "Error: pod/web-1: timed out", "pod/late condition met")
	if strings.Index(got, "pod/web-1") > strings.Index(got, "pod/late") {
		t.Errorf("results not in input order:\n%s", got)
	}
}

func TestWaitJSONPathNullIsUnset(t *testing.T) {
	t.Parallel()
	e := newWaitEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods/nully", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"nully","namespace":"default","uid":"u"},"status":{"phase":null}}`)
	got, isErr := e.call(t, "wait", map[string]any{"resource": "pod/nully", "for": "jsonpath={.status.phase}", "timeout": "20ms"})
	if !isErr {
		t.Errorf("a null field counted as existing: %s", got)
	}
}

func TestWaitJSONPathSecretIsRedacted(t *testing.T) {
	t.Parallel()
	const secret = `{"kind":"Secret","apiVersion":"v1","metadata":{"name":"db","namespace":"default","uid":"u"},"data":{"password":"c2VjcmV0"}}`
	for _, tc := range []struct {
		name   string
		reveal bool
		want   bool // condition met
	}{
		{"redacted", false, false},
		{"revealed", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newWaitEnv(t)
			if tc.reveal {
				e = newEnv(t, revealSecrets)
				e.srv.Poll = time.Millisecond
			}
			e.api.Route("GET json /api/v1/namespaces/default/secrets/db", secret)
			got, isErr := e.call(t, "wait", map[string]any{"resource": "secret/db", "for": "jsonpath={.data.password}=c2VjcmV0", "timeout": "20ms"})
			if isErr == tc.want {
				t.Errorf("guess at the Secret value: met=%v, want %v: %s", !isErr, tc.want, got)
			}
		})
	}
}
