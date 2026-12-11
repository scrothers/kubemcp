package read

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/registry"
)

// tpod is a Pod fixture. lbls and ports are JSON object and array bodies.
func tpod(name, ns, lbls, ports string, ready bool, ip string) string {
	status, waiting := "True", `"state":{"running":{}}`
	if !ready {
		status, waiting = "False", `"state":{"waiting":{"reason":"CrashLoopBackOff"}}`
	}
	return fmt.Sprintf(`{"kind":"Pod","apiVersion":"v1","metadata":{"name":%q,"namespace":%q,"uid":"u-%s","labels":{%s}},
		"spec":{"containers":[{"name":"app","ports":[%s]}]},
		"status":{"phase":"Running","podIP":%q,"conditions":[{"type":"Ready","status":%q}],"containerStatuses":[{"name":"app","ready":%v,%s}]}}`,
		name, ns, name, lbls, ports, ip, status, ready, waiting)
}

func tsvc(selector, ports string) string {
	sel := ""
	if selector != "" {
		sel = `"selector":{` + selector + `},`
	}
	return fmt.Sprintf(`{"kind":"Service","apiVersion":"v1","metadata":{"name":"web","namespace":"default","uid":"svc1"},"spec":{%s"type":"ClusterIP","clusterIP":"10.96.0.9","ports":[%s]}}`, sel, ports)
}

func endpointSlice(conds ...string) string {
	eps := make([]string, 0, len(conds))
	for _, c := range conds {
		eps = append(eps, `{"addresses":["10.0.0.1"],"conditions":{`+c+`}}`)
	}
	return `{"kind":"EndpointSliceList","apiVersion":"discovery.k8s.io/v1","items":[{"metadata":{"name":"web-abc","namespace":"default"},"endpoints":[` + strings.Join(eps, ",") + `]}]}`
}

// byLabels serves a list of objects, filtered by the request's labelSelector.
func byLabels(items ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		sel := labels.Everything()
		if s := r.URL.Query().Get("labelSelector"); s != "" {
			sel, _ = labels.Parse(s)
		}
		var kept []json.RawMessage
		for _, it := range items {
			u := &unstructured.Unstructured{}
			_ = u.UnmarshalJSON([]byte(it))
			if sel.Matches(labels.Set(u.GetLabels())) {
				kept = append(kept, json.RawMessage(it))
			}
		}
		out, _ := json.Marshal(map[string]any{"kind": "List", "apiVersion": "v1", "metadata": map[string]any{}, "items": kept})
		_, _ = w.Write(out)
	}
}

func nsJSON(name, lbls string) string {
	return fmt.Sprintf(`{"kind":"Namespace","apiVersion":"v1","metadata":{"name":%q,"labels":{%s}}}`, name, lbls)
}

func policyList(ns string, policies ...string) string {
	items := make([]string, 0, len(policies))
	for _, p := range policies {
		name, spec, _ := strings.Cut(p, "|")
		items = append(items, fmt.Sprintf(`{"kind":"NetworkPolicy","apiVersion":"networking.k8s.io/v1","metadata":{"name":%q,"namespace":%q},"spec":%s}`, name, ns, spec))
	}
	return `{"kind":"NetworkPolicyList","apiVersion":"networking.k8s.io/v1","items":[` + strings.Join(items, ",") + `]}`
}

// traceEnv serves NetworkPolicy and a Service web in default selecting
// app=web on port 80 → 8080, with one ready pod web-1 declaring 8080, a
// client pod in default and the given endpoint slice conditions.
func traceEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	cat, _ := e.srv.Clusters.All()[0].Catalog.(*kubetest.FakeCatalog)
	cat.SetSnapshot(registry.NewSnapshot(2, append(kubetest.TestKinds(),
		kubetest.K("networking.k8s.io", "v1", "NetworkPolicy", "networkpolicies", true))...))
	web1 := tpod("web-1", "default", `"app":"web"`, `{"containerPort":8080,"name":"http"}`, true, "10.0.0.1")
	client := tpod("client", "default", `"app":"client"`, "", true, "10.0.0.2")
	e.api.Route("GET json /api/v1/namespaces/default/services/web", tsvc(`"app":"web"`, `{"name":"http","port":80,"targetPort":8080}`))
	e.api.Handle("GET json /api/v1/namespaces/default/pods", byLabels(web1, client))
	e.api.Route("GET json /api/v1/namespaces/default/pods/client", client)
	e.api.Route("GET json /api/v1/namespaces/default/pods/web-1", web1)
	e.api.Route("GET json /apis/discovery.k8s.io/v1/namespaces/default/endpointslices", endpointSlice(`"ready":true,"serving":true`))
	e.api.Route("GET json /apis/networking.k8s.io/v1/namespaces/default/networkpolicies", policyList("default"))
	e.api.Route("GET json /api/v1/namespaces/default", nsJSON("default", `"kubernetes.io/metadata.name":"default"`))
	return e
}

func traceCall(t *testing.T, e *env, args map[string]any) string {
	t.Helper()
	text, isErr := e.call(t, "trace", args)
	if isErr {
		t.Fatalf("trace failed: %s", text)
	}
	return text
}

func TestTraceHealthyService(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	text := traceCall(t, e, map[string]any{"to": "svc/web", "from": "pod/client"})
	kubetest.WantContains(t, text,
		"Trace to service/web (namespace default) from Pod/client (namespace default)\n",
		"✓ Service web: ClusterIP 10.96.0.9\n",
		"✓ Selector: 1 pod match app=web (1 ready)\n",
		"✓ Endpoints: 1 ready, 0 not ready (1 serving, 0 terminating)\n",
		"✓ Ports: TCP/80 → 8080\n",
		"✓ Ingress policy: Pod/web-1 on TCP/8080: no ingress policy selects the pod, so all ingress is allowed\n",
		"✓ Egress policy: Pod/client to Pod/web-1 on TCP/8080: no egress policy selects Pod/client, so all egress is allowed\n",
		"Result: no blocking hop found in what was checked.\n")
	kubetest.WantNotContains(t, text, "CNI", "✗", "⚠")
}

func TestTraceSelectorNoMatchNearMiss(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/pods", byLabels(
		tpod("web-typo", "default", `"app":"wbe","tier":"x"`, "", true, "10.0.0.5"),
		tpod("web-other", "default", `"app":"web2"`, "", true, "10.0.0.6"),
		tpod("unrelated", "default", `"db":"yes"`, "", true, "10.0.0.7")))
	e.api.Route("GET json /apis/discovery.k8s.io/v1/namespaces/default/endpointslices", `{"kind":"EndpointSliceList","apiVersion":"discovery.k8s.io/v1","items":[]}`)
	text := traceCall(t, e, map[string]any{"to": "svc/web"})
	kubetest.WantContains(t, text,
		"✗ Selector: no pods match app=web in namespace default\n",
		"    - near miss Pod/web-other: app: wants web, has web2\n",
		"    - near miss Pod/web-typo: app: wants web, has wbe\n",
		"✗ Endpoints: no EndpointSlices exist for the Service\n",
		"Result: blocked at Selector, Endpoints.\n")
	kubetest.WantNotContains(t, text, "unrelated")
}

func TestTraceNotReadyEndpoints(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/pods", byLabels(
		tpod("web-1", "default", `"app":"web"`, `{"containerPort":8080}`, false, "10.0.0.1"),
		tpod("web-2", "default", `"app":"web"`, `{"containerPort":8080}`, true, "10.0.0.2")))
	e.api.Route("GET json /apis/discovery.k8s.io/v1/namespaces/default/endpointslices", endpointSlice(`"ready":false,"serving":false`, `"ready":true`, `"ready":false,"serving":true,"terminating":true`))
	text := traceCall(t, e, map[string]any{"to": "svc/web"})
	kubetest.WantContains(t, text,
		"⚠ Endpoints: 1 ready, 2 not ready (2 serving, 1 terminating)\n",
		"    - Pod/web-1 is not ready: container app waiting: CrashLoopBackOff\n")

	e.api.Route("GET json /apis/discovery.k8s.io/v1/namespaces/default/endpointslices", endpointSlice(`"ready":false`))
	text = traceCall(t, e, map[string]any{"to": "svc/web"})
	kubetest.WantContains(t, text, "✗ Endpoints: no ready endpoints: 0 ready, 1 not ready")
}

func TestTraceTargetPorts(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/services/web", tsvc(`"app":"web"`,
		`{"name":"http","port":80,"targetPort":"web"},{"name":"admin","port":9000,"targetPort":9001},{"name":"ok","port":81,"targetPort":"http"}`))
	text := traceCall(t, e, map[string]any{"to": "svc/web"})
	kubetest.WantContains(t, text,
		"✗ Ports: TCP/81 → http\n",
		`    - TCP/80 → web: no selected pod declares a container port named "web", so the Service has no target port`+"\n",
		"    - TCP/9000 → 9001: no selected pod declares containerPort 9001")

	text = traceCall(t, e, map[string]any{"to": "svc/web", "port": "admin"})
	kubetest.WantContains(t, text, "⚠ Ports:")
	kubetest.WantNotContains(t, text, "TCP/81", "TCP/80")

	text = traceCall(t, e, map[string]any{"to": "svc/web", "port": "81"})
	kubetest.WantContains(t, text, "✓ Ports: TCP/81 → http\n")

	if out, isErr := e.call(t, "trace", map[string]any{"to": "svc/web", "port": "nope"}); !isErr || !strings.Contains(out, `has no port "nope"`) {
		t.Errorf("unknown port: isErr=%v %q", isErr, out)
	}
}

func TestTraceIngressDenyAll(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	deny := `{"podSelector":{}}`
	e.api.Route("GET json /apis/networking.k8s.io/v1/namespaces/default/networkpolicies", policyList("default", "deny-all|"+deny))
	e.api.Route("GET json /api/v1/namespaces/ops/pods/prober", tpod("prober", "ops", `"app":"prober"`, "", true, "10.1.0.4"))
	e.api.Route("GET json /api/v1/namespaces/ops", nsJSON("ops", `"team":"sre"`))

	args := map[string]any{"to": "svc/web", "from": "pod/prober", "fromNamespace": "ops"}
	text := traceCall(t, e, args)
	kubetest.WantContains(t, text,
		"✗ Ingress policy: Pod/web-1 on TCP/8080: blocked. Ingress policy deny-all selects the pod, and no rule allows Pod/prober (namespace ops, labels app=prober)\n",
		"Result: blocked at Ingress policy.\n",
		"NetworkPolicies take effect only if the cluster's network plugin (CNI) enforces them.")

	// A rule with a namespaceSelector and a podSelector in one peer needs both.
	allow := `{"podSelector":{},"ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"team":"sre"}},"podSelector":{"matchLabels":{"app":"prober"}}}],"ports":[{"port":8080}]}]}`
	e.api.Route("GET json /apis/networking.k8s.io/v1/namespaces/default/networkpolicies", policyList("default", "deny-all|"+deny, "allow-sre|"+allow))
	text = traceCall(t, e, args)
	kubetest.WantContains(t, text, "✓ Ingress policy: Pod/web-1 on TCP/8080: allowed by allow-sre\n", "Result: no blocking hop found")

	// The same peers as separate entries would let the namespace in, but a pod
	// with the wrong labels in the right namespace is still blocked.
	e.api.Route("GET json /api/v1/namespaces/ops/pods/prober", tpod("prober", "ops", `"app":"other"`, "", true, "10.1.0.4"))
	text = traceCall(t, e, args)
	kubetest.WantContains(t, text, "✗ Ingress policy: Pod/web-1 on TCP/8080: blocked.")
}

func TestTraceForbiddenNamespace(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	allow := `{"podSelector":{},"ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"team":"sre"}}}]}]}`
	e.api.Route("GET json /apis/networking.k8s.io/v1/namespaces/default/networkpolicies", policyList("default", "allow-sre|"+allow))
	e.api.Route("GET json /api/v1/namespaces/ops/pods/prober", tpod("prober", "ops", `"app":"prober"`, "", true, "10.1.0.4"))
	e.api.Handle("GET json /api/v1/namespaces/ops", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", `namespaces "ops" is forbidden`)
	})
	text := traceCall(t, e, map[string]any{"to": "svc/web", "from": "pod/prober", "fromNamespace": "ops"})
	kubetest.WantContains(t, text,
		"⚠ Ingress policy: Pod/web-1 on TCP/8080: possibly blocked.",
		"    - policy allow-sre has namespaceSelector rules that could not be evaluated\n",
		"namespace ops not read:", "namespaceSelector rules were not evaluated")
}

func TestTraceEgressDNS(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	egress := `{"podSelector":{"matchLabels":{"app":"client"}},"policyTypes":["Egress"],"egress":[{"to":[{"podSelector":{"matchLabels":{"app":"web"}}}],"ports":[{"port":8080}]}]}`
	e.api.Route("GET json /apis/networking.k8s.io/v1/namespaces/default/networkpolicies", policyList("default", "client-egress|"+egress))
	e.api.Route("GET json /api/v1/namespaces/kube-system", nsJSON("kube-system", `"kubernetes.io/metadata.name":"kube-system"`))
	text := traceCall(t, e, map[string]any{"to": "svc/web", "from": "pod/client"})
	kubetest.WantContains(t, text,
		"✓ Egress policy: Pod/client to Pod/web-1 on TCP/8080: allowed by client-egress\n",
		"✗ Egress DNS: egress policy client-egress selects the source pod and allows no UDP/53 to kube-dns",
		"Result: blocked at Egress DNS.\n")

	// Allowing DNS fixes it.
	dns := `{"podSelector":{"matchLabels":{"app":"client"}},"policyTypes":["Egress"],"egress":[{"to":[{"namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":"kube-system"}}}],"ports":[{"port":53,"protocol":"UDP"}]}]}`
	e.api.Route("GET json /apis/networking.k8s.io/v1/namespaces/default/networkpolicies", policyList("default", "client-egress|"+egress, "allow-dns|"+dns))
	text = traceCall(t, e, map[string]any{"to": "svc/web", "from": "pod/client"})
	kubetest.WantContains(t, text, "✓ Egress DNS: UDP/53 to kube-dns is allowed", "Result: no blocking hop found")

	// For a pod destination, the DNS problem is a warning.
	e.api.Route("GET json /apis/networking.k8s.io/v1/namespaces/default/networkpolicies", policyList("default", "client-egress|"+egress))
	text = traceCall(t, e, map[string]any{"to": "pod/web-1", "from": "pod/client"})
	kubetest.WantContains(t, text, "⚠ Egress DNS:")
}

func TestTraceIngressSummary(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	allow := `{"podSelector":{"matchLabels":{"app":"web"}},"ingress":[{"from":[{"podSelector":{"matchLabels":{"app":"client"}}}],"ports":[{"port":8080}]}]}`
	e.api.Route("GET json /apis/networking.k8s.io/v1/namespaces/default/networkpolicies", policyList("default", "web-in|"+allow))
	text := traceCall(t, e, map[string]any{"to": "svc/web"})
	kubetest.WantContains(t, text,
		"⚠ Ingress policy: Pod/web-1: ingress is restricted by web-in; it allows\n",
		"    - web-in: pods app=client in namespace default; ports TCP/8080\n")

	e.api.Route("GET json /apis/networking.k8s.io/v1/namespaces/default/networkpolicies", policyList("default", `deny|{"podSelector":{}}`))
	text = traceCall(t, e, map[string]any{"to": "svc/web"})
	kubetest.WantContains(t, text, "✗ Ingress policy: Pod/web-1: policy deny selects the pod and allows nothing, so all ingress is denied")
}

func TestTraceNetworkPolicyUnavailable(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	e.api.Handle("GET json /apis/networking.k8s.io/v1/namespaces/default/networkpolicies", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "networkpolicies is forbidden")
	})
	text := traceCall(t, e, map[string]any{"to": "svc/web", "from": "pod/client"})
	kubetest.WantContains(t, text, "NetworkPolicies in namespace default not read:", "policies were not evaluated")

	// A cluster that doesn't serve NetworkPolicy.
	e2 := newEnv(t)
	e2.api.Route("GET json /api/v1/namespaces/default/services/web", tsvc(`"app":"web"`, `{"port":80}`))
	e2.api.Route("GET json /api/v1/namespaces/default/pods", `{"kind":"PodList","apiVersion":"v1","items":[`+tpod("web-1", "default", `"app":"web"`, `{"containerPort":80}`, true, "10.0.0.1")+`]}`)
	e2.api.Route("GET json /apis/discovery.k8s.io/v1/namespaces/default/endpointslices", endpointSlice(`"ready":true`))
	text = traceCall(t, e2, map[string]any{"to": "svc/web", "from": "pod/web-1"})
	kubetest.WantContains(t, text, "NetworkPolicy is not served by this cluster")
}

func TestTraceDestinations(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	e.api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web", `{"kind":"Deployment","apiVersion":"apps/v1","metadata":{"name":"web","namespace":"default"},"spec":{"selector":{"matchLabels":{"app":"web"}}}}`)

	text := traceCall(t, e, map[string]any{"to": "deploy/web", "port": "http"})
	kubetest.WantContains(t, text, "✓ Destination: deployment.apps/web: 1 pod (1 ready)", "Pod/web-1: no ingress policy selects")

	text = traceCall(t, e, map[string]any{"to": "pod/web-1"})
	kubetest.WantContains(t, text, "✓ Destination: pod/web-1: 1 pod (1 ready)")

	text = traceCall(t, e, map[string]any{"to": "pod/web-1", "port": "9999"})
	kubetest.WantContains(t, text, "⚠ Destination:", "containerPort 9999 is not declared")

	text = traceCall(t, e, map[string]any{"to": "pod/web-1", "port": "metrics"})
	kubetest.WantContains(t, text, "✗ Destination:", `no pod declares a container port named "metrics"`)

	e.api.Route("GET json /api/v1/namespaces/default/pods/client", tpod("client", "default", `"app":"client"`, "", false, "10.0.0.2"))
	if out, isErr := e.call(t, "trace", map[string]any{"to": "pod/client"}); !isErr || !strings.Contains(out, "declares no container ports") {
		t.Errorf("pod without ports and no port arg: isErr=%v %q", isErr, out)
	}
	text = traceCall(t, e, map[string]any{"to": "pod/client", "port": "80"})
	kubetest.WantContains(t, text, "⚠ Destination: pod/client: 1 pod (0 ready)", "Pod/client is not ready")

	e.api.Handle("GET json /api/v1/namespaces/default/pods", byLabels())
	text = traceCall(t, e, map[string]any{"to": "deploy/web", "port": "80"})
	kubetest.WantContains(t, text, "✗ Destination: deployment.apps/web has no pods")
}

func TestTraceServiceKinds(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/services/ext", `{"kind":"Service","apiVersion":"v1","metadata":{"name":"ext","namespace":"default"},"spec":{"type":"ExternalName","externalName":"db.example.com"}}`)
	text := traceCall(t, e, map[string]any{"to": "svc/ext"})
	kubetest.WantContains(t, text, "✓ Service ext: ExternalName → db.example.com; a DNS alias with no pods or endpoints", "Result: no blocking hop")
	kubetest.WantNotContains(t, text, "Selector")

	e.api.Route("GET json /api/v1/namespaces/default/services/manual", `{"kind":"Service","apiVersion":"v1","metadata":{"name":"manual","namespace":"default"},"spec":{"clusterIP":"None","ports":[{"port":80}]}}`)
	e.api.Route("GET json /apis/discovery.k8s.io/v1/namespaces/default/endpointslices", endpointSlice(`"ready":true`))
	text = traceCall(t, e, map[string]any{"to": "svc/manual"})
	kubetest.WantContains(t, text, "headless", "⚠ Selector: the Service has no selector", "✓ Endpoints: 1 ready")
}

func TestTraceErrors(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	for name, args := range map[string]map[string]any{
		"no name":              {"to": "svc"},
		"two names":            {"to": "svc/a svc/b"},
		"missing service":      {"to": "svc/nope"},
		"cluster scoped":       {"to": "node/n1"},
		"missing from pod":     {"to": "svc/web", "from": "pod/ghost"},
		"workload no selector": {"to": "cm/x"},
	} {
		if out, isErr := e.call(t, "trace", args); !isErr {
			t.Errorf("%s: want an error, got %q", name, out)
		}
	}
	res, _, err := e.srv.Trace(t.Context(), nil, TraceInput{To: "svc/web"})
	if err != nil || res == nil {
		t.Errorf("Trace(nil request) = %v, %v", res, err)
	}
}

func TestDiagnoseService(t *testing.T) {
	t.Parallel()
	e := traceEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/events", noEvents)
	e.api.Route("GET table /apis/discovery.k8s.io/v1/namespaces/default/endpointslices", metaTable())
	e.api.Handle("GET json /api/v1/namespaces/default/pods", byLabels(tpod("web-typo", "default", `"app":"wbe"`, "", true, "10.0.0.5")))
	e.api.Route("GET json /apis/discovery.k8s.io/v1/namespaces/default/endpointslices", `{"kind":"EndpointSliceList","apiVersion":"discovery.k8s.io/v1","items":[]}`)
	text, isErr := e.call(t, "diagnose", map[string]any{"resource": "svc/web"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text,
		"[blocker] Service/web: Selector: no pods match app=web in namespace default\n",
		"   - near miss Pod/web-typo: app: wants web, has wbe\n",
		"[blocker] Service/web: Endpoints: no EndpointSlices exist for the Service")
}
