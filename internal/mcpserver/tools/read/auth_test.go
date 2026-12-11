package read

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/glob"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

// accessReviewer answers SelfSubjectAccessReviews: get, list and create
// are allowed, delete is explicitly denied, and the rest are not allowed.

func accessReviewer() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var review struct {
			Spec map[string]map[string]any `json:"spec"`
		}
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &review)
		var attrs map[string]any
		for _, a := range review.Spec {
			attrs = a
		}
		status := map[string]any{"allowed": false}
		switch attrs["verb"] {
		case "get", "list", "create":
			status = map[string]any{"allowed": true, "reason": "RBAC: allowed by ClusterRoleBinding \"dev\""}
		case "delete":
			status = map[string]any{"allowed": false, "denied": true, "reason": "policy says no"}
		case "watch":
			status = map[string]any{"allowed": false, "evaluationError": "webhook down"}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"kind": "SelfSubjectAccessReview", "apiVersion": "authorization.k8s.io/v1", "status": status})
	}
}

func TestAuthCanI(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Handle("POST json /apis/authorization.k8s.io/v1/selfsubjectaccessreviews", accessReviewer())
	runToolCases(t, e, "auth_can_i", []toolCase{
		{Name: "one verb", Args: map[string]any{"verb": "get", "resource": "pods"},
			Want: []string{"get pods in namespace default: yes (RBAC: allowed by ClusterRoleBinding \"dev\")"}},
		{Name: "several verbs and a name", Args: map[string]any{"verb": "create, delete,patch,watch", "resource": "deploy/web", "namespace": "prod"},
			Want: []string{
				`create deployments.apps "web" in namespace prod: yes`,
				"RBAC allows this, but kubemcp is read-only for this context",
				`delete deployments.apps "web" in namespace prod: no (explicitly denied; policy says no)`,
				`patch deployments.apps "web" in namespace prod: no`,
				"evaluation error: webhook down",
				`context "kind-test" is read-only: start kubemcp with --allow-write`,
			}},
		{Name: "subresource across namespaces", Args: map[string]any{"verb": "get", "resource": "pods", "subresource": "log", "allNamespaces": true},
			Want: []string{"get pods/log in all namespaces: yes"}},
		{Name: "cluster-scoped", Args: map[string]any{"verb": "list", "resource": "ns"}, Want: []string{"list namespaces: yes"}},
		{Name: "star", Args: map[string]any{"verb": "*", "resource": "*"}, Want: []string{"* * in namespace default: no"}},
		{Name: "non-resource URL", Args: map[string]any{"verb": "get", "nonResourceURL": "/healthz"}, Want: []string{"get /healthz: yes"}},
		{Name: "no verb", Args: map[string]any{"resource": "pods"}, WantErr: true, Want: []string{"verb is required"}},
		{Name: "no resource", Args: map[string]any{"verb": "get"}, WantErr: true, Want: []string{"resource or nonResourceURL"}},
		{Name: "url and resource", Args: map[string]any{"verb": "get", "resource": "pods", "nonResourceURL": "/x"}, WantErr: true},
		{Name: "two types", Args: map[string]any{"verb": "get", "resource": "pods,svc"}, WantErr: true, Want: []string{"one resource type"}},
		{Name: "bad args", Args: map[string]any{"verb": "get", "resource": "a/b/c"}, WantErr: true},
		{Name: "unknown kind", Args: map[string]any{"verb": "get", "resource": "gizmos"}, WantErr: true},
		{Name: "unknown context", Args: map[string]any{"verb": "get", "nonResourceURL": "/x", "context": "nope"}, WantErr: true},
		{Name: "star unknown context", Args: map[string]any{"verb": "get", "resource": "*", "context": "nope"}, WantErr: true},
	})
}

func TestAuthCanIAttributes(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Handle("POST json /apis/authorization.k8s.io/v1/selfsubjectaccessreviews", accessReviewer())
	e.call(t, "auth_can_i", map[string]any{"verb": "patch", "resource": "deploy/web", "namespace": "prod", "subresource": "scale"})
	reqs := e.api.Recorded()
	if len(reqs) != 1 {
		t.Fatalf("%d requests", len(reqs))
	}
	var review struct {
		Spec struct {
			ResourceAttributes map[string]string `json:"resourceAttributes"`
		} `json:"spec"`
	}
	if err := json.Unmarshal([]byte(reqs[0].Body), &review); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"verb": "patch", "group": "apps", "version": "v1", "resource": "deployments", "subresource": "scale", "name": "web", "namespace": "prod"}
	for k, v := range want {
		if got := review.Spec.ResourceAttributes[k]; got != v {
			t.Errorf("%s = %q, want %q", k, got, v)
		}
	}
}

func TestAuthCanIWritable(t *testing.T) {
	t.Parallel()
	e := newEnv(t, func(b *tools.Base) { b.Clusters.SetWritable(glob.Set{glob.MustCompile("*")}) })
	e.api.Handle("POST json /apis/authorization.k8s.io/v1/selfsubjectaccessreviews", accessReviewer())
	text, _ := e.call(t, "auth_can_i", map[string]any{"verb": "create", "resource": "pods"})
	kubetest.WantNotContains(t, text, "read-only")
}

func TestAuthCanIErrors(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Handle("POST json /apis/authorization.k8s.io/v1/selfsubjectaccessreviews", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusUnauthorized, "Unauthorized", "Unauthorized")
	})
	text, isErr := e.call(t, "auth_can_i", map[string]any{"verb": "get", "resource": "pods"})
	if !isErr {
		t.Fatalf("no error: %s", text)
	}
	kubetest.WantContains(t, text, "selfsubjectaccessreviews", "log in again")
	text, isErr = e.call(t, "auth_can_i", map[string]any{"list": true})
	if !isErr || !strings.Contains(text, "selfsubjectrulesreviews") {
		t.Errorf("list without the API: %v %s", isErr, text)
	}
	if _, isErr := e.call(t, "auth_can_i", map[string]any{"list": true, "context": "nope"}); !isErr {
		t.Error("list on an unknown context succeeded")
	}
}

func TestAuthCanIList(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	var spec string
	e.api.Handle("POST json /apis/authorization.k8s.io/v1/selfsubjectrulesreviews", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		spec = string(body)
		_, _ = io.WriteString(w, `{"kind":"SelfSubjectRulesReview","apiVersion":"authorization.k8s.io/v1","status":{
			"resourceRules":[
				{"verbs":["get","list"],"apiGroups":[""],"resources":["pods","services"]},
				{"verbs":["*"],"apiGroups":["apps"],"resources":["deployments"],"resourceNames":["web"]}],
			"nonResourceRules":[{"verbs":["get"],"nonResourceURLs":["/healthz","/version"]}],
			"incomplete":true,"evaluationError":"webhook down"}}`)
	})
	text, isErr := e.call(t, "auth_can_i", map[string]any{"list": true, "namespace": "prod"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text,
		"Rules in namespace prod:", "RESOURCES", "NON-RESOURCE URLS",
		"pods, services", "[get list]", "deployments.apps", "[web]", "[*]",
		"[/healthz /version]", "may be incomplete", "Evaluation error: webhook down", "read-only")
	if !strings.Contains(spec, `"namespace":"prod"`) {
		t.Errorf("rules review spec = %s", spec)
	}
}

func TestAuthWhoAmI(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("POST json /apis/authentication.k8s.io/v1/selfsubjectreviews", `{"kind":"SelfSubjectReview","apiVersion":"authentication.k8s.io/v1",
		"status":{"userInfo":{"username":"kubernetes-admin","uid":"u-1","groups":["kubeadm:cluster-admins","system:authenticated"],
		"extra":{"b":["2"],"a":["1","x"]}}}}`)
	text, isErr := e.call(t, "auth_whoami", nil)
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "Username", "kubernetes-admin", "UID", "u-1",
		"[kubeadm:cluster-admins system:authenticated]", "Extra: a", "[1 x]",
		"Context: kind-test (default namespace default)", "kubemcp writes: refused")
	if a, b := strings.Index(text, "Extra: a"), strings.Index(text, "Extra: b"); a > b {
		t.Error("extra keys not sorted")
	}

	w := newEnv(t, func(b *tools.Base) { b.Clusters.SetWritable(glob.Set{glob.MustCompile("*")}) })
	w.api.Route("POST json /apis/authentication.k8s.io/v1beta1/selfsubjectreviews", `{"kind":"SelfSubjectReview","status":{"userInfo":{"username":"old"}}}`)
	text, _ = w.call(t, "auth_whoami", nil)
	kubetest.WantContains(t, text, "old", "kubemcp writes: allowed")

	none := newEnv(t)
	text, isErr = none.call(t, "auth_whoami", nil)
	if !isErr || !strings.Contains(text, "doesn't serve SelfSubjectReview") {
		t.Errorf("no review API: %v %s", isErr, text)
	}
	none.api.Handle("POST json /apis/authentication.k8s.io/v1/selfsubjectreviews", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "nope")
	})
	if text, isErr = none.call(t, "auth_whoami", nil); !isErr || !strings.Contains(text, "selfsubjectreviews") {
		t.Errorf("forbidden: %v %s", isErr, text)
	}
	if _, isErr = none.call(t, "auth_whoami", map[string]any{"context": "nope"}); !isErr {
		t.Error("unknown context succeeded")
	}
}
