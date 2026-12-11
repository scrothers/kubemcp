package read

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

// podTable is a pod table of n rows, each padded to about pad bytes.
func podTable(n, pad int, next string) string {
	rows := make([]string, n)
	for i := range rows {
		rows[i] = fmt.Sprintf(`{"cells":["p%d","%s"],"object":{"metadata":{"name":"p%d","namespace":"default"}}}`, i, strings.Repeat("x", pad), i)
	}
	return `{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{"continue":"` + next + `"},` +
		`"columnDefinitions":[{"name":"Name","type":"string"},{"name":"Note","type":"string"}],"rows":[` + strings.Join(rows, ",") + `]}`
}

func TestGetKeepsContinueLines(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET table /api/v1/namespaces/default/pods", podTable(1, 1, "p2"))
	e.api.Route("GET table /api/v1/namespaces/default/secrets", podTable(1, 1, "s2"))
	got, _ := e.call(t, "get", map[string]any{"resource": "pods,secrets"})
	kubetest.WantContains(t, got, "More pods: call again with resource=pod and continue=p2", "More secrets: call again with resource=secret and continue=s2")

	// Cut to fit, the continue line survives.
	e.api.Route("GET table /api/v1/namespaces/default/pods", podTable(3000, 200, "big"))
	got, _ = e.call(t, "get", map[string]any{"resource": "pods"})
	if len(got) > kube.MaxOutputBytes || !strings.HasSuffix(got, "More results: call again with continue=big\n") {
		t.Errorf("len %d, tail %q", len(got), got[max(0, len(got)-120):])
	}
	kubetest.WantContains(t, got, "output truncated", getHint)
}

func TestGetKeepsEachKindsContinueToken(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/services", `{"kind":"ServiceList","apiVersion":"v1","metadata":{},"items":[]}`)
	for _, args := range []map[string]any{
		{"resource": "pods,services", "output": "jsonpath={.items[*].metadata.name}"},
		{"resource": "pods,services", "output": "yaml"},
	} {
		got, _ := e.call(t, "get", args)
		kubetest.WantContains(t, got, "More pods: call again with resource=pod and continue=more")
		kubetest.WantNotContains(t, got, "More services")
	}
}

func TestGetObjectsFitWholeItems(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	items := make([]string, 3000)
	for i := range items {
		items[i] = fmt.Sprintf(`{"kind":"ConfigMap","apiVersion":"v1","metadata":{"name":"c%d","namespace":"default"},"data":{"k":"%s"}}`, i, strings.Repeat("v", 200))
	}
	e.api.Route("GET json /api/v1/namespaces/default/configmaps", `{"kind":"ConfigMapList","apiVersion":"v1","metadata":{"continue":"c2"},"items":[`+strings.Join(items, ",")+`]}`)
	for _, format := range []string{"yaml", "json"} {
		got, _ := e.call(t, "get", map[string]any{"resource": "configmaps", "output": format})
		if len(got) > kube.MaxOutputBytes {
			t.Errorf("%s: len %d", format, len(got))
		}
		kubetest.WantContains(t, got, "of 3000 items dropped", "lower limit")
		// The token points past every fetched item, so it can't reach the
		// dropped ones and must not be offered.
		kubetest.WantNotContains(t, got, "output truncated", "continue: c2", `"continue": "c2"`, "call again with continue")
	}

	// A missing name is reported after the objects found.
	got, isErr := e.call(t, "get", map[string]any{"resource": "pods web-1 nope", "output": "yaml"})
	if isErr {
		t.Fatalf("error: %s", got)
	}
	kubetest.WantContains(t, got, "name: web-1", "Error: ")
	if _, isErr := e.call(t, "get", map[string]any{"resource": "pods nope", "output": "yaml"}); !isErr {
		t.Error("no error when every name is missing")
	}
}

func TestLogsKeepNewestLines(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/pods/web-1/log", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		for i := range 40000 {
			fmt.Fprintf(w, "line %06d\n", i)
		}
	})
	got, _ := e.call(t, "logs", map[string]any{"resource": "web-1", "tail": -1})
	if len(got) > kube.MaxOutputBytes || !strings.HasSuffix(got, "line 039999\n") {
		t.Errorf("len %d, tail %q", len(got), got[max(0, len(got)-40):])
	}
	kubetest.WantContains(t, got, "earlier lines dropped, showing the newest", logHint)
	kubetest.WantNotContains(t, got, "line 000000")
}

func TestDescribeCountsUnseen(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods", `{"kind":"PodList","apiVersion":"v1","metadata":{"continue":"x","remainingItemCount":40},"items":[`+kubetest.Pod+`]}`)
	got, _ := e.call(t, "describe", map[string]any{"resource": "pods"})
	kubetest.WantContains(t, got, "… 40 more not shown")
	e.api.Route("GET json /api/v1/namespaces/default/pods", `{"kind":"PodList","apiVersion":"v1","metadata":{"continue":"x"},"items":[`+kubetest.Pod+`]}`)
	got, _ = e.call(t, "describe", map[string]any{"resource": "pods"})
	kubetest.WantContains(t, got, "… at least 0 more not shown")
}

func TestEventsSayWhatWasDropped(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	got, _ := e.call(t, "events", map[string]any{"limit": 1})
	kubetest.WantContains(t, got, "Showing the newest 1 of 2 events")

	page := make([]string, kube.Page)
	for i := range page {
		page[i] = fmt.Sprintf(`{"metadata":{"name":"e%d","namespace":"default"},"type":"Normal","reason":"R","involvedObject":{"kind":"Pod","name":"p"}}`, i)
	}
	e.api.Route("GET json /api/v1/namespaces/default/events", `{"kind":"EventList","apiVersion":"v1","metadata":{"continue":"again"},"items":[`+strings.Join(page, ",")+`]}`)
	got, _ = e.call(t, "events", nil)
	kubetest.WantContains(t, got, fmt.Sprintf("Only the first %d events were read", maxEvents))
}

func TestTopCapsRows(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	items := make([]string, maxTopRows+5)
	for i := range items {
		items[i] = fmt.Sprintf(`{"metadata":{"name":"p%d","namespace":"default"},"containers":[{"name":"c","usage":{"cpu":"%dm","memory":"1Mi"}}]}`, i, i)
	}
	e.api.Route("GET json /apis/metrics.k8s.io/v1beta1/namespaces/default/pods", `{"kind":"PodMetricsList","apiVersion":"metrics.k8s.io/v1beta1","metadata":{},"items":[`+strings.Join(items, ",")+`]}`)
	got, _ := e.call(t, "top", map[string]any{"resource": "pods", "sortBy": "cpu"})
	kubetest.WantContains(t, got, fmt.Sprintf("Showing the first %d of %d rows", maxTopRows, maxTopRows+5), "p504")
	kubetest.WantNotContains(t, got, "p0 ")
}
