package read

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/registry"
	"github.com/scrothers/kubemcp/internal/timeline"
)

// secretValue is what a Secret's data and annotations hold in these
// tests; no output may ever contain it.
const secretValue = "fake-value-for-tests"

// mfJSON is one managedFields entry; fields is its fieldsV1 document.
func mfJSON(manager, op, at, sub, fields string) string {
	s := ""
	if sub != "" {
		s = `,"subresource":` + fmt.Sprintf("%q", sub)
	}
	return fmt.Sprintf(`{"manager":%q,"operation":%q,"apiVersion":"v1","time":%q,"fieldsType":"FieldsV1","fieldsV1":%s%s}`, manager, op, at, fields, s)
}

// metaJSON is an object's metadata, created long before the window.
func metaJSON(name string, extra string, mfs ...string) string {
	if extra != "" {
		extra += ","
	}
	return fmt.Sprintf(`{"name":%q,"namespace":"default","uid":"uid-%s","creationTimestamp":"2026-12-01T00:00:00Z",%s"managedFields":[%s]}`, name, name, extra, strings.Join(mfs, ","))
}

// changeTable is a Table whose rows carry the given metadata, as
// includeObject=Metadata returns.
func changeTable(metas ...string) string {
	rows := make([]string, len(metas))
	for i, m := range metas {
		rows[i] = `{"cells":["x"],"object":{"kind":"PartialObjectMetadata","apiVersion":"meta.k8s.io/v1","metadata":` + m + `}}`
	}
	return `{"kind":"Table","apiVersion":"meta.k8s.io/v1","columnDefinitions":[{"name":"Name","type":"string"}],"rows":[` + strings.Join(rows, ",") + `]}`
}

func listJSON(kind string, items ...string) string {
	return fmt.Sprintf(`{"kind":%q,"apiVersion":"v1","metadata":{},"items":[%s]}`, kind+"List", strings.Join(items, ","))
}

func rsJSON(name string, rev int, created, image string) string {
	return fmt.Sprintf(`{"kind":"ReplicaSet","apiVersion":"apps/v1","metadata":{"name":%q,"namespace":"default","uid":"uid-%s","creationTimestamp":%q,`+
		`"annotations":{"deployment.kubernetes.io/revision":"%d"},`+
		`"ownerReferences":[{"apiVersion":"apps/v1","kind":"Deployment","name":"web","uid":"uid-web","controller":true}]},`+
		`"spec":{"template":{"metadata":{"labels":{"app":"web"}},"spec":{"containers":[{"name":"app","image":%q}]}}}}`, name, name, created, rev, image)
}

const imageFields = `{"f:spec":{"f:template":{"f:spec":{"f:containers":{"k:{\"name\":\"app\"}":{".":{},"f:image":{}}}}}}}`

// withExtraKinds adds HPAs and PDBs to the default backend's catalog.
func withExtraKinds(e *env) {
	cat, _ := e.srv.Clusters.All()[0].Catalog.(*kubetest.FakeCatalog)
	cat.SetSnapshot(registry.NewSnapshot(2, append(kubetest.TestKinds(),
		kubetest.K("autoscaling", "v2", "HorizontalPodAutoscaler", "horizontalpodautoscalers", true),
		kubetest.K("policy", "v1", "PodDisruptionBudget", "poddisruptionbudgets", true))...))
}

func TestChangesNamespace(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	api := e.api
	api.Route("GET table /apis/apps/v1/namespaces/default/deployments", changeTable(
		metaJSON("web", "", mfJSON("kubectl-set-image", "Update", "2026-12-10T11:50:00Z", "", imageFields)),
		metaJSON("old", "", mfJSON("kubectl", "Update", "2026-12-10T08:00:00Z", "", imageFields)),
		metaJSON("busy", "", mfJSON("kube-controller-manager", "Update", "2026-12-10T11:59:00Z", "status", `{"f:status":{"f:replicas":{}}}`)),
	))
	api.Route("GET table /api/v1/namespaces/default/configmaps", changeTable(
		metaJSON("app-config", "", mfJSON("kubectl-edit", "Update", "2026-12-10T11:45:00Z", "", `{"f:data":{"f:log.level":{}}}`))))
	api.Route("GET table /api/v1/namespaces/default/secrets", changeTable(
		metaJSON("db-creds", `"annotations":{"kubectl.kubernetes.io/last-applied-configuration":"`+secretValue+`"}`,
			mfJSON("kubectl", "Update", "2026-12-10T11:55:00Z", "", `{"f:data":{"f:password":{},"f:user":{}},"f:metadata":{"f:annotations":{"f:kubectl.kubernetes.io/last-applied-configuration":{}}}}`))))
	api.Handle("GET table /api/v1/namespaces/default/services", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "services is forbidden")
	})
	api.Route("GET json /apis/apps/v1/namespaces/default/replicasets", listJSON("ReplicaSet",
		rsJSON("web-1", 1, "2026-12-10T09:00:00Z", "nginx:1.26"),
		rsJSON("web-2", 2, "2026-12-10T11:50:00Z", "nginx:1.27")))

	api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web", strings.ReplaceAll(kubetest.Deployment, "uid-deploy", "uid-web"))

	text, isErr := e.call(t, "changes", nil)
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text,
		"Changes in namespace default, last 1h",
		"AGE", "OBJECT", "CHANGE", "BY",
		"deployment/web", "updated spec.template.spec.containers[app].image", "kubectl-set-image",
		"configmap/app-config", "updated data.log.level", "kubectl-edit",
		"secret/db-creds", "updated data.password, data.user", "metadata.annotations.kubectl.kubernetes.io/last-applied-configuration",
		"rollout: revision 1 → 2 (images app=nginx:1.26 → app=nginx:1.27)", "(details [1])",
		"Details:\n[1] deployment/web: rollout: revision 1 → 2", "-  - image: nginx:1.26", "+  - image: nginx:1.27",
		"pod/web-1", "container web terminated: Error (exit 1), restarts 12",
		"Warning BackOff: Back-off restarting failed container (x12)",
		"no access to services (forbidden)",
	)
	kubetest.WantNotContains(t, text, secretValue, "deployment/old", "deployment/busy", "Normal Scheduled", "statefulset", "not read")
	// Oldest first: the 11:45 edit comes before the 11:50 one, and the
	// restart at 11:58 last.
	if i, j := strings.Index(text, "configmap/app-config"), strings.Index(text, "deployment/web"); i < 0 || j < 0 || i > j {
		t.Errorf("entries out of order:\n%s", text)
	}
}

func TestChangesNamespaceStatusAndWindow(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET table /apis/apps/v1/namespaces/default/deployments", changeTable(
		metaJSON("busy", "", mfJSON("kube-controller-manager", "Update", "2026-12-10T11:59:00Z", "status", `{"f:status":{"f:replicas":{}}}`)),
		metaJSON("web", "", mfJSON("kubectl", "Update", "2026-12-10T11:30:00Z", "", `{"f:spec":{"f:replicas":{}}}`)),
	))
	runToolCases(t, e, "changes", []toolCase{
		{Name: "status hidden by default", Args: map[string]any{"kinds": []string{"deploy"}}, Want: []string{"deployment/web"}, NotWant: []string{"deployment/busy", "status.replicas"}},
		{Name: "status on request", Args: map[string]any{"kinds": []string{"deploy"}, "includeStatus": true}, Want: []string{"deployment/busy", "updated status.replicas", "kube-controller-manager (status)"}},
		{Name: "window excludes older changes", Args: map[string]any{"kinds": []string{"deploy"}, "since": "1m"}, Want: []string{"No changes found in namespace default in the last 1m"}, NotWant: []string{"deployment/web"}},
		{Name: "window keeps recent ones", Args: map[string]any{"kinds": []string{"deploy"}, "since": "10m"}, Want: []string{"last 10m", "Warning BackOff"}, NotWant: []string{"deployment/web"}},
		{Name: "days", Args: map[string]any{"kinds": []string{"deploy"}, "since": "2d"}, Want: []string{"last 2d"}},
		{Name: "limit keeps the newest", Args: map[string]any{"kinds": []string{"deploy"}, "includeStatus": true, "limit": 1},
			Want: []string{"(newest 1 of 4 entries", "deployment/busy", "Older entries were left out"}, NotWant: []string{"deployment/web"}},
		{Name: "unknown kind is skipped with a note", Args: map[string]any{"kinds": []string{"deploy", "nosuchkind"}}, Want: []string{"deployment/web", `kind "nosuchkind" skipped`}},
		{Name: "unserved default kind is skipped quietly", Args: map[string]any{"kinds": []string{"ingress"}}, Want: []string{`kind "ingress" skipped`}, NotWant: []string{"not read"}},
		{Name: "cluster-scoped kind is skipped", Args: map[string]any{"kinds": []string{"node"}}, Want: []string{`kind "node" skipped: not a listable namespaced kind`}},
		{Name: "bad since", Args: map[string]any{"since": "yesterday"}, WantErr: true, Want: []string{"since"}},
		{Name: "bad days", Args: map[string]any{"since": "xd"}, WantErr: true, Want: []string{"since"}},
		{Name: "since too long", Args: map[string]any{"since": "8d"}, WantErr: true, Want: []string{"at most 7d"}},
		{Name: "bad limit", Args: map[string]any{"limit": 9999}, WantErr: true, Want: []string{"limit"}},
		{Name: "unknown context", Args: map[string]any{"context": "nope"}, WantErr: true, Want: []string{"unknown context"}},
	})
}

func TestChangesObject(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	withExtraKinds(e)
	api := e.api
	api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web", `{"kind":"Deployment","apiVersion":"apps/v1",
	  "metadata":`+metaJSON("web", `"labels":{"app":"web"}`, mfJSON("kubectl-set-image", "Update", "2026-12-10T11:50:00Z", "", imageFields))+`,
	  "spec":{"replicas":2,"selector":{"matchLabels":{"app":"web"}},"template":{"metadata":{"labels":{"app":"web"}},
	    "spec":{"volumes":[{"name":"cfg","configMap":{"name":"app-config"}},{"name":"cred","secret":{"secretName":"db-creds"}}],
	      "containers":[{"name":"app","image":"nginx:1.27"}]}}}}`)
	api.Route("GET json /apis/apps/v1/namespaces/default/replicasets", listJSON("ReplicaSet",
		rsJSON("web-1", 1, "2026-12-10T09:00:00Z", "nginx:1.26"),
		rsJSON("web-2", 2, "2026-12-10T11:50:00Z", "nginx:1.27")))
	api.Route("GET json /api/v1/namespaces/default/services", listJSON("Service",
		`{"metadata":`+metaJSON("web-svc", "", mfJSON("helm", "Update", "2026-12-10T11:30:00Z", "", `{"f:spec":{"f:ports":{}}}`))+`,"spec":{"selector":{"app":"web"}}}`,
		`{"metadata":`+metaJSON("other-svc", "", mfJSON("helm", "Update", "2026-12-10T11:30:00Z", "", `{"f:spec":{"f:type":{}}}`))+`,"spec":{"selector":{"app":"other"}}}`,
		`{"metadata":`+metaJSON("headless", "", mfJSON("helm", "Update", "2026-12-10T11:30:00Z", "", `{"f:spec":{"f:type":{}}}`))+`,"spec":{}}`))
	api.Route("GET json /apis/autoscaling/v2/namespaces/default/horizontalpodautoscalers", listJSON("HorizontalPodAutoscaler",
		`{"metadata":`+metaJSON("web", "", mfJSON("kubectl-patch", "Update", "2026-12-10T11:20:00Z", "", `{"f:spec":{"f:maxReplicas":{}}}`))+`,"spec":{"scaleTargetRef":{"kind":"Deployment","name":"web"}}}`,
		`{"metadata":`+metaJSON("other", "", mfJSON("kubectl-patch", "Update", "2026-12-10T11:20:00Z", "", `{"f:spec":{"f:minReplicas":{}}}`))+`,"spec":{"scaleTargetRef":{"kind":"Deployment","name":"other"}}}`))
	api.Route("GET json /apis/policy/v1/namespaces/default/poddisruptionbudgets", listJSON("PodDisruptionBudget",
		`{"metadata":`+metaJSON("web-pdb", "", mfJSON("kubectl", "Update", "2026-12-10T11:25:00Z", "", `{"f:spec":{"f:minAvailable":{}}}`))+`,"spec":{"selector":{"matchLabels":{"app":"web"}}}}`,
		`{"metadata":`+metaJSON("bad-pdb", "", mfJSON("kubectl", "Update", "2026-12-10T11:25:00Z", "", `{"f:spec":{"f:minAvailable":{}}}`))+`,"spec":{"selector":"oops"}}`))
	api.Route("GET table /api/v1/namespaces/default/configmaps/app-config", changeTable(
		metaJSON("app-config", "", mfJSON("kubectl-edit", "Update", "2026-12-10T11:40:00Z", "", `{"f:data":{"f:log.level":{}}}`))))
	api.Route("GET table /api/v1/namespaces/default/secrets/db-creds", changeTable(
		metaJSON("db-creds", `"annotations":{"note":"`+secretValue+`"}`, mfJSON("kubectl", "Update", "2026-12-10T11:35:00Z", "", `{"f:data":{"f:password":{}}}`))))
	noSecretData := func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("secret data requested: %s", r.URL.Path)
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "no")
	}
	api.Handle("GET json /api/v1/namespaces/default/secrets/db-creds", noSecretData)
	api.Handle("GET json /api/v1/namespaces/default/secrets", noSecretData)

	text, isErr := e.call(t, "changes", map[string]any{"resource": "deploy/web", "since": "2h"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text,
		"Changes in deployment.apps/web, last 2h",
		"deployment/web", "updated spec.template.spec.containers[app].image", "kubectl-set-image",
		"rollout: revision 1 → 2", "-  - image: nginx:1.26", "+  - image: nginx:1.27",
		"pod/web-1", " created\n", "container web terminated",
		"service/web-svc", "updated spec.ports", "horizontalpodautoscaler/web", "updated spec.maxReplicas",
		"poddisruptionbudget/web-pdb",
		"configmap/app-config", "updated data.log.level",
		"secret/db-creds", "updated data.password",
		"Warning BackOff",
	)
	kubetest.WantNotContains(t, text, secretValue, "other-svc", "headless", "horizontalpodautoscaler/other", "bad-pdb")
	if n := strings.Count(text, "Warning BackOff"); n != 1 {
		t.Errorf("event repeated %d times, want once:\n%s", n, text)
	}
}

func TestChangesObjectKinds(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	api := e.api
	api.Route("GET table /api/v1/namespaces/default/secrets/db", changeTable(
		metaJSON("db", `"annotations":{"note":"`+secretValue+`"}`, mfJSON("kubectl", "Update", "2026-12-10T11:35:00Z", "", `{"f:data":{"f:password":{}},"f:type":{}}`))))
	api.Handle("GET json /api/v1/namespaces/default/secrets/db", func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("secret fetched: %s", r.URL.Path)
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "no")
	})
	api.Route("GET json /api/v1/namespaces/default/pods/web-1", kubetest.Pod)
	api.Route("GET json /apis/example.com/v1/namespaces/default/widgets/w", `{"kind":"Widget","apiVersion":"example.com/v1",
	  "metadata":`+metaJSON("w", "", mfJSON("kubectl", "Apply", "2026-12-10T11:30:00Z", "", `{"f:spec":{"f:color":{}}}`))+`}`)
	api.Route("GET json /apis/batch/v1/namespaces/default/cronjobs/nightly", `{"kind":"CronJob","apiVersion":"batch/v1",
	  "metadata":`+metaJSON("nightly", "", mfJSON("kubectl", "Update", "2026-12-10T11:30:00Z", "", `{"f:spec":{"f:schedule":{}}}`))+`,
	  "spec":{"jobTemplate":{"spec":{"template":{"metadata":{"labels":{"job":"n"}},"spec":{"containers":[{"name":"c","image":"i","envFrom":[{"secretRef":{"name":"db"}}]}]}}}}}}`)
	api.Route("GET table /api/v1/nodes", changeTable(`{"name":"n1"}`))
	api.Route("GET json /api/v1/nodes/n1", `{"kind":"Node","apiVersion":"v1","metadata":`+metaJSON("n1", "", mfJSON("kubelet", "Update", "2026-12-10T11:30:00Z", "", `{"f:spec":{"f:unschedulable":{}}}`))+`}`)

	runToolCases(t, e, "changes", []toolCase{
		{Name: "secret: key names only", Args: map[string]any{"resource": "secret/db"},
			Want: []string{"secret/db", "updated data.password, type", "kubectl"}, NotWant: []string{secretValue}},
		{Name: "pod", Args: map[string]any{"resource": "pod/web-1", "since": "2h"},
			Want: []string{"pod/web-1", "container web terminated: Error", "Warning BackOff"}},
		{Name: "custom resource", Args: map[string]any{"resource": "widget/w"}, Want: []string{"widget/w", "applied spec.color"}},
		{Name: "cronjob follows its secret refs", Args: map[string]any{"resource": "cronjob/nightly"},
			Want: []string{"cronjob/nightly", "updated spec.schedule", "secret/db", "updated data.password"}, NotWant: []string{secretValue}},
		{Name: "cluster-scoped", Args: map[string]any{"resource": "node/n1"}, Want: []string{"node/n1", "updated spec.unschedulable"}},
		{Name: "quiet object", Args: map[string]any{"resource": "deploy/web", "since": "1m"}, Want: []string{"No changes found in deployment.apps/web in the last 1m."}},
		{Name: "needs a name", Args: map[string]any{"resource": "deploy"}, WantErr: true, Want: []string{"needs object names"}},
		{Name: "one object only", Args: map[string]any{"resource": "deploy/web svc/x"}, WantErr: true, Want: []string{"one object"}},
		{Name: "missing object", Args: map[string]any{"resource": "deploy/gone"}, WantErr: true, Want: []string{"gone"}},
		{Name: "missing secret", Args: map[string]any{"resource": "secret/gone"}, WantErr: true, Want: []string{"gone"}},
	})
}

func TestChangesToleratesNilRequest(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET table /api/v1/namespaces/default/configmaps", changeTable(
		metaJSON("app", "", mfJSON("kubectl-edit", "Update", "2026-12-10T11:45:00Z", "", `{"f:data":{"f:k":{}}}`))))
	res, _, err := e.srv.Changes(context.Background(), nil, ChangesInput{Kinds: []string{"configmap"}})
	if err != nil {
		t.Fatal(err)
	}
	tc, ok := res.Content[0].(*mcp.TextContent)
	if !ok || !strings.Contains(tc.Text, "updated data.k") {
		t.Fatalf("result = %+v", res.Content)
	}
	report, err := e.srv.ChangesReport(context.Background(), "", "default", "")
	if err != nil {
		t.Fatal(err)
	}
	// The default scan adds the pod restart and event entries the kinds
	// filter above left out; the shared body is the same renderer.
	if !strings.Contains(report, "configmap/app") || !strings.Contains(report, "Changes in namespace default") {
		t.Errorf("report = %s", report)
	}
	if _, err := e.srv.ChangesReport(context.Background(), "", "default", "forever"); err == nil {
		t.Error("ChangesReport accepted a bad window")
	}
}

func TestChangesDoesNotRegisterWithoutTitle(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	tool, ok := e.tools(t)["changes"]
	if !ok {
		t.Fatal("changes not registered")
	}
	if tool.Title == "" || tool.Annotations == nil || !tool.Annotations.ReadOnlyHint {
		t.Errorf("tool = %+v", tool)
	}
}

func TestParseSince(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in      string
		want    time.Duration
		wantErr bool
	}{
		{"", time.Hour, false},
		{"90m", 90 * time.Minute, false},
		{"2d", 48 * time.Hour, false},
		{"0.5d", 12 * time.Hour, false},
		{"7d", 7 * 24 * time.Hour, false},
		{"168h", 7 * 24 * time.Hour, false},
		{"0s", 0, true},
		{"-1h", 0, true},
		{"8d", 0, true},
		{"soon", 0, true},
		{"d", 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			t.Parallel()
			got, err := parseSince(tt.in)
			if (err != nil) != tt.wantErr || got != tt.want {
				t.Errorf("parseSince(%q) = %v, %v", tt.in, got, err)
			}
		})
	}
}

func TestMountedConfig(t *testing.T) {
	t.Parallel()
	spec := map[string]any{
		"volumes": []any{
			map[string]any{"name": "a", "configMap": map[string]any{"name": "cm-vol"}},
			map[string]any{"name": "b", "secret": map[string]any{"secretName": "sec-vol"}},
			map[string]any{"name": "c", "projected": map[string]any{"sources": []any{
				map[string]any{"configMap": map[string]any{"name": "cm-proj"}},
				map[string]any{"secret": map[string]any{"name": "sec-proj"}},
				"junk",
			}}},
			map[string]any{"name": "d", "emptyDir": map[string]any{}},
		},
		"initContainers": []any{map[string]any{"envFrom": []any{map[string]any{"configMapRef": map[string]any{"name": "cm-env"}}}}},
		"containers": []any{
			map[string]any{
				"envFrom": []any{map[string]any{"secretRef": map[string]any{"name": "sec-env"}}, "junk"},
				"env": []any{
					map[string]any{"valueFrom": map[string]any{"configMapKeyRef": map[string]any{"name": "cm-vol"}}},
					map[string]any{"valueFrom": map[string]any{"secretKeyRef": map[string]any{"name": "sec-key"}}},
					map[string]any{"value": "plain"},
					"junk",
				},
			},
			"junk",
		},
	}
	cms, secrets := mountedConfig(spec)
	if want := []string{"cm-env", "cm-proj", "cm-vol"}; !slices.Equal(cms, want) {
		t.Errorf("configmaps = %v, want %v", cms, want)
	}
	if want := []string{"sec-env", "sec-key", "sec-proj", "sec-vol"}; !slices.Equal(secrets, want) {
		t.Errorf("secrets = %v, want %v", secrets, want)
	}
	if cms, secrets := mountedConfig(nil); len(cms)+len(secrets) != 0 {
		t.Errorf("nil spec: %v %v", cms, secrets)
	}
}

func TestEventAndRestartEntries(t *testing.T) {
	t.Parallel()
	opt := timeline.Options{Since: kubetest.FixedNow.Add(-time.Hour)}
	events := []unstructured.Unstructured{
		{Object: map[string]any{"type": "Normal", "reason": "Pulled", "message": "noise", "lastTimestamp": "2026-12-10T11:30:00Z", "involvedObject": map[string]any{"kind": "Pod", "name": "a"}}},
		{Object: map[string]any{"type": "Normal", "reason": "Killing", "message": "Stopping", "lastTimestamp": "2026-12-10T11:30:00Z", "reportingComponent": "kubelet", "involvedObject": map[string]any{"kind": "Pod", "name": "a"}}},
		{Object: map[string]any{"type": "Warning", "reason": "Old", "message": "too old", "lastTimestamp": "2026-12-10T08:00:00Z", "involvedObject": map[string]any{"kind": "Pod", "name": "a"}}},
	}
	got := eventEntries(events, opt)
	if len(got) != 1 || got[0].Object != "pod/a" || got[0].By != "kubelet" || got[0].Change != "Normal Killing: Stopping" {
		t.Errorf("eventEntries = %+v", got)
	}

	pod := &unstructured.Unstructured{Object: map[string]any{
		"metadata": map[string]any{"name": "p"},
		"status": map[string]any{
			"initContainerStatuses": []any{map[string]any{"name": "init", "restartCount": int64(1),
				"lastState": map[string]any{"terminated": map[string]any{"reason": "Error", "exitCode": int64(2), "finishedAt": "2026-12-10T11:10:00Z"}}}},
			"containerStatuses": []any{
				map[string]any{"name": "ok"},
				map[string]any{"name": "old", "lastState": map[string]any{"terminated": map[string]any{"finishedAt": "2026-12-10T01:00:00Z"}}},
				map[string]any{"name": "bad", "lastState": map[string]any{"terminated": map[string]any{"finishedAt": "soon"}}},
				"junk",
			},
		},
	}}
	rs := restartEntries(pod, opt)
	if len(rs) != 1 || rs[0].Change != "container init terminated: Error (exit 2), restarts 1" || rs[0].By != "kubelet" {
		t.Errorf("restartEntries = %+v", rs)
	}
}

func TestRevisionEntries(t *testing.T) {
	t.Parallel()
	opt := timeline.Options{Since: kubetest.FixedNow.Add(-time.Hour)}
	src := func(created string, anno map[string]string, mfs ...string) *unstructured.Unstructured {
		u := &unstructured.Unstructured{}
		if err := u.UnmarshalJSON([]byte(`{"kind":"ReplicaSet","apiVersion":"apps/v1","metadata":{"name":"rs","creationTimestamp":"` + created + `","managedFields":[` + strings.Join(mfs, ",") + `]}}`)); err != nil {
			t.Fatal(err)
		}
		u.SetAnnotations(anno)
		return u
	}
	tmpl := func(image string) map[string]any {
		return map[string]any{"spec": map[string]any{"containers": []any{map[string]any{"name": "app", "image": image}}}}
	}
	revs := []Revision{
		{Number: 1, Template: tmpl("a:1"), Source: src("2026-12-10T08:00:00Z", nil)},
		{Number: 2, Template: tmpl("a:2"), Source: src("2026-12-10T09:00:00Z", nil), ChangeCause: "kubectl set image"},
		// A rollback to revision 1's template renumbered it to 3: its
		// creation is old, its annotation was set in the window.
		{Number: 3, Template: tmpl("a:1"), Source: src("2026-12-10T08:00:00Z", map[string]string{revisionHistoryAnno: "1"},
			mfJSON("kube-controller-manager", "Update", "2026-12-10T11:40:00Z", "", `{"f:metadata":{"f:annotations":{"f:deployment.kubernetes.io/revision":{}}}}`))},
		// Same template as the one before.
		{Number: 4, Template: tmpl("a:1"), Source: src("2026-12-10T11:50:00Z", nil)},
	}
	got := revisionEntries("deployment/web", revs, opt)
	if len(got) != 2 {
		t.Fatalf("entries = %+v", got)
	}
	if got[0].Change != "rollout: revision 2 → 3 (images app=a:2 → app=a:1)" || !strings.Contains(got[0].Detail, "-- image: a:2") && !strings.Contains(got[0].Detail, "image: a:1") {
		t.Errorf("rollback entry = %+v", got[0])
	}
	if got[1].Change != "rollout: revision 3 → 4 (template unchanged)" || got[1].Detail != "" {
		t.Errorf("no-op entry = %+v", got[1])
	}
	first := revisionEntries("deployment/web", revs[:1], timeline.Options{Since: kubetest.FixedNow.Add(-24 * time.Hour)})
	if len(first) != 1 || first[0].Change != "rollout: revision 1 (app=a:1)" || first[0].Detail != "" {
		t.Errorf("first revision = %+v", first)
	}
}

func TestRelates(t *testing.T) {
	t.Parallel()
	obj := &unstructured.Unstructured{Object: map[string]any{"kind": "Deployment", "metadata": map[string]any{"name": "web"}}}
	pdb := func(sel any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"selector": sel}}}
	}
	podLabels := map[string]string{"app": "web"}
	tests := []struct {
		name string
		kind string
		item *unstructured.Unstructured
		want bool
	}{
		{"pdb matches", "PodDisruptionBudget", pdb(map[string]any{"matchLabels": map[string]any{"app": "web"}}), true},
		{"pdb other", "PodDisruptionBudget", pdb(map[string]any{"matchLabels": map[string]any{"app": "x"}}), false},
		{"pdb empty selector", "PodDisruptionBudget", pdb(map[string]any{}), false},
		{"pdb without selector", "PodDisruptionBudget", &unstructured.Unstructured{Object: map[string]any{}}, false},
		{"pdb bad selector", "PodDisruptionBudget", pdb(map[string]any{"matchExpressions": []any{map[string]any{"key": "app", "operator": "Bogus"}}}), false},
		{"service matches", "Service", &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"selector": map[string]any{"app": "web"}}}}, true},
		{"service without selector", "Service", &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{}}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := relates(tt.kind, tt.item, obj, podLabels); got != tt.want {
				t.Errorf("relates = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestPodTemplateHelpers(t *testing.T) {
	t.Parallel()
	pod := &unstructured.Unstructured{Object: map[string]any{
		"kind": "Pod", "metadata": map[string]any{"labels": map[string]any{"app": "p"}},
		"spec": map[string]any{"containers": []any{}},
	}}
	if podTemplateSpec(pod) == nil || podTemplateLabels(pod)["app"] != "p" {
		t.Error("a pod is its own template")
	}
	cm := &unstructured.Unstructured{Object: map[string]any{"kind": "ConfigMap", "metadata": map[string]any{}}}
	if podTemplateSpec(cm) != nil {
		t.Error("a ConfigMap has no pod template")
	}
}
