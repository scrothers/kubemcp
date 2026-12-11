package write

import (
	"bytes"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

const nightlyCron = `{"kind":"CronJob","apiVersion":"batch/v1","metadata":{"name":"nightly","namespace":"default","uid":"cj-uid"},
  "spec":{"schedule":"0 0 * * *","jobTemplate":{"metadata":{"labels":{"app":"nightly"}},"spec":{"template":{"spec":{"containers":[{"name":"c","image":"busybox"}]}}}}}}`

func newCreateEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	e.api.Handle("POST json /api/v1/namespaces/default/configmaps", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"name":"same"`) {
			kubetest.WriteStatus(w, http.StatusConflict, "AlreadyExists", `configmaps \"same\" already exists`)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		applyEcho(w, r)
	})
	e.api.Handle("POST json /apis/batch/v1/namespaces/default/jobs", applyEcho)
	e.api.Route("GET json /apis/batch/v1/namespaces/default/cronjobs/nightly", nightlyCron)
	e.api.Route("GET json /apis/batch/v1/namespaces/default/cronjobs/empty", `{"kind":"CronJob","apiVersion":"batch/v1","metadata":{"name":"empty"},"spec":{}}`)
	return e
}

func TestCreate(t *testing.T) {
	t.Parallel()
	e := newCreateEnv(t)
	runToolCases(t, e, "create", []toolCase{
		{Name: "created", Args: map[string]any{"manifest": cmManifest("new", "1")}, Want: []string{"configmap/new created\n"}},
		{Name: "dry run", Args: map[string]any{"manifest": cmManifest("new", "1"), "dryRun": true}, Want: []string{"configmap/new created (server dry run)"}},
		{Name: "exists", Args: map[string]any{"manifest": cmManifest("same", "1")}, WantErr: true, Want: []string{`configmaps "same" already exists in namespace default (use apply`}},
		{Name: "no create verb", Args: map[string]any{"manifest": "apiVersion: metrics.k8s.io/v1beta1\nkind: NodeMetrics\nmetadata: {name: x}\n"}, WantErr: true, Want: []string{"does not support create"}},
		{Name: "unknown kind", Args: map[string]any{"manifest": "apiVersion: v9\nkind: Gizmo\nmetadata: {name: g}\n"}, WantErr: true},
		{Name: "job from cronjob", Args: map[string]any{"fromCronJob": "cronjob/nightly", "jobName": "nightly-now"}, Want: []string{"job.batch/nightly-now created"}},
		{Name: "job default name", Args: map[string]any{"fromCronJob": "cj/nightly"}, Want: []string{"job.batch/nightly-manual-1796904000 created"}},
		{Name: "cronjob missing", Args: map[string]any{"fromCronJob": "cronjob/gone"}, WantErr: true, Want: []string{"not found"}},
		{Name: "cronjob without template", Args: map[string]any{"fromCronJob": "cronjob/empty"}, WantErr: true, Want: []string{"no jobTemplate"}},
		{Name: "bad from", Args: map[string]any{"fromCronJob": "deploy/web"}, WantErr: true, Want: []string{"cronjob/NAME"}},
		{Name: "both", Args: map[string]any{"fromCronJob": "cronjob/nightly", "manifest": "x"}, WantErr: true},
		{Name: "stray job name", Args: map[string]any{"jobName": "x", "manifest": cmManifest("new", "1")}, WantErr: true},
		{Name: "batch not served", Args: map[string]any{"fromCronJob": "cronjob/nightly", "context": "bare"}, WantErr: true, Want: []string{"not served"}},
		{Name: "unknown context", Args: map[string]any{"fromCronJob": "cronjob/nightly", "context": "nope"}, WantErr: true},
	})
}

func TestCreateJobBody(t *testing.T) {
	t.Parallel()
	e := newCreateEnv(t)
	e.call(t, "create", map[string]any{"fromCronJob": "cronjob/nightly", "jobName": "j"})
	reqs := e.writes()
	if len(reqs) != 1 {
		t.Fatalf("requests = %+v", reqs)
	}
	for _, want := range []string{`"cronjob.kubernetes.io/instantiate":"manual"`, `"app":"nightly"`, `"uid":"cj-uid"`, `"controller":true`, `"image":"busybox"`, `"kind":"Job"`} {
		if !strings.Contains(reqs[0].Body, want) {
			t.Errorf("job body missing %s: %s", want, reqs[0].Body)
		}
	}
}

func TestPatch(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/configmaps/same", cmLive("same", "1"))
	e.api.Route("PATCH json /api/v1/namespaces/default/configmaps/same", cmLive("same", "1"))
	e.api.Route("GET json /api/v1/namespaces/default/configmaps/changed", cmLive("changed", "0"))
	e.api.Route("PATCH json /api/v1/namespaces/default/configmaps/changed", cmLive("changed", "1"))
	e.api.Route("GET json /apis/example.com/v1/namespaces/default/widgets/w", `{"kind":"Widget","apiVersion":"example.com/v1","metadata":{"name":"w"}}`)
	e.api.Route("PATCH json /apis/example.com/v1/namespaces/default/widgets/w", `{"kind":"Widget","apiVersion":"example.com/v1","metadata":{"name":"w"},"spec":{"color":"red"}}`)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web/scale", webScale)
	e.api.Route("PATCH json /apis/apps/v1/namespaces/default/deployments/web/scale", strings.Replace(webScale, `"replicas":2`, `"replicas":5`, 1))
	runToolCases(t, e, "patch", []toolCase{
		{Name: "changed", Args: map[string]any{"resource": "cm/changed", "patch": `{"data":{"a":"1"}}`}, Want: []string{"configmap/changed patched\n"}},
		{Name: "no change", Args: map[string]any{"resource": "configmap same", "patch": "data:\n  a: \"1\"\n"}, Want: []string{"configmap/same patched (no change)"}},
		{Name: "dry run", Args: map[string]any{"resource": "cm/changed", "patch": `{}`, "dryRun": true}, Want: []string{"patched (server dry run)"}},
		{Name: "crd", Args: map[string]any{"resource": "widget/w", "patch": `{"spec":{"color":"red"}}`}, Want: []string{"widget.example.com/w patched"}},
		{Name: "subresource", Args: map[string]any{"resource": "deploy/web", "patch": `{"spec":{"replicas":5}}`, "subresource": "scale", "type": "merge"}, Want: []string{"deployment.apps/web patched"}},
		{Name: "missing", Args: map[string]any{"resource": "cm/gone", "patch": `{}`}, WantErr: true, Want: []string{`configmaps "gone" not found`}},
		{Name: "patch fails", Args: map[string]any{"resource": "pod/web-1", "patch": `{}`}, WantErr: true, Want: []string{"dry run was rejected", "pod/web-1"}},
		{Name: "bad type", Args: map[string]any{"resource": "cm/same", "patch": `{}`, "type": "magic"}, WantErr: true, Want: []string{"want strategic, merge or json"}},
		{Name: "bad patch", Args: map[string]any{"resource": "cm/same", "patch": "{nope"}, WantErr: true, Want: []string{"not valid JSON or YAML"}},
		{Name: "empty patch", Args: map[string]any{"resource": "cm/same", "patch": " "}, WantErr: true},
		{Name: "no patch verb", Args: map[string]any{"resource": "nodes.metrics.k8s.io/x", "patch": `{}`}, WantErr: true, Want: []string{"does not support patch"}},
		{Name: "needs names", Args: map[string]any{"resource": "configmaps", "patch": `{}`}, WantErr: true},
	})
}

func TestPatchTypes(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/configmaps/same", cmLive("same", "1"))
	e.api.Route("PATCH json /api/v1/namespaces/default/configmaps/same", cmLive("same", "1"))
	e.api.Route("GET json /apis/example.com/v1/namespaces/default/widgets/w", `{"kind":"Widget","apiVersion":"example.com/v1","metadata":{"name":"w"}}`)
	e.api.Route("PATCH json /apis/example.com/v1/namespaces/default/widgets/w", `{"kind":"Widget","apiVersion":"example.com/v1","metadata":{"name":"w"}}`)
	e.call(t, "patch", map[string]any{"resource": "cm/same", "patch": `{}`})
	e.call(t, "patch", map[string]any{"resource": "widget/w", "patch": `{}`})
	e.call(t, "patch", map[string]any{"resource": "cm/same", "patch": `[{"op":"remove","path":"/data/a"}]`, "type": "json"})
	e.call(t, "patch", map[string]any{"resource": "cm/same", "patch": `{}`, "type": "strategic"})
	// None of these patches changes anything, so only the dry runs are sent.
	reqs := e.dryRuns()
	if len(e.writes()) != 0 {
		t.Errorf("a patch that changes nothing wrote: %+v", e.writes())
	}
	got := make([]string, 0, len(reqs))
	for _, r := range reqs {
		got = append(got, r.ContentType)
	}
	want := []string{"application/strategic-merge-patch+json", "application/merge-patch+json", "application/json-patch+json", "application/strategic-merge-patch+json"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("content types = %v, want %v", got, want)
	}
}
