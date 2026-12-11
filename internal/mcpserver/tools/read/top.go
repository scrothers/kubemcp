package read

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/output"
)

const topDescription = "Like `kubectl top`: current CPU and memory use of pods or nodes from the metrics API " +
	"(needs metrics-server or another metrics.k8s.io provider). resource: `pods`, `pod NAME`, `nodes` or " +
	"`node NAME`."

var (
	podMetricsGVR  = schema.GroupVersionResource{Group: "metrics.k8s.io", Version: "v1beta1", Resource: "pods"}
	nodeMetricsGVR = schema.GroupVersionResource{Group: "metrics.k8s.io", Version: "v1beta1", Resource: "nodes"}
	nodesGVR       = schema.GroupVersionResource{Version: "v1", Resource: "nodes"}
)

// errNoMetrics reports a cluster without a metrics.k8s.io provider.
var errNoMetrics = errors.New("metrics API not available: install metrics-server (metrics.k8s.io/v1beta1 is not served)")

type topInput struct {
	Context       string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource      string `json:"resource" jsonschema:"pods or nodes, optionally followed by a name"`
	Namespace     string `json:"namespace,omitempty" jsonschema:"-n: namespace for pods; omit for the context's default namespace"`
	AllNamespaces bool   `json:"allNamespaces,omitempty" jsonschema:"-A: pods across all namespaces"`
	Selector      string `json:"selector,omitempty" jsonschema:"-l: label selector"`
	Containers    bool   `json:"containers,omitempty" jsonschema:"--containers: one row per container"`
	SortBy        string `json:"sortBy,omitempty" jsonschema:"--sort-by: cpu or memory, highest first"`
}

// usageRow is one row of top output.
type usageRow struct {
	namespace, pod, name string
	cpu, mem             resource.Quantity
	cpuPct, memPct       string
}

func (s *Tools) top(ctx context.Context, _ *mcp.CallToolRequest, in topInput) (*mcp.CallToolResult, any, error) {
	if in.SortBy != "" && in.SortBy != "cpu" && in.SortBy != "memory" {
		return nil, nil, fmt.Errorf("%w: sortBy %q: want cpu or memory", kube.ErrArgs, in.SortBy)
	}
	kind, name, _ := strings.Cut(strings.TrimSpace(in.Resource), " ")
	kind, slashName, _ := strings.Cut(kind, "/")
	name = strings.TrimSpace(name + slashName)
	b, err := s.Clusters.Backend(ctx, in.Context)
	if err != nil {
		return nil, nil, err
	}
	var rows []usageRow
	var notes []string
	var nodes bool
	switch kind {
	case "pods", "pod", "po":
		rows, err = s.topPods(ctx, b, name, in)
	case "nodes", "node", "no":
		nodes = true
		rows, notes, err = s.topNodes(ctx, b, name, in.Selector)
	default:
		return nil, nil, fmt.Errorf("%w: resource %q: want pods or nodes", kube.ErrArgs, in.Resource)
	}
	if err != nil {
		return nil, nil, err
	}
	if len(rows) == 0 {
		return tools.Text("No resources found.\n"), nil, nil
	}
	sortUsage(rows, in.SortBy)
	if len(rows) > maxTopRows {
		notes = append(notes, fmt.Sprintf("Showing the first %d of %d rows; sort with sortBy, or narrow with namespace or selector.", maxTopRows, len(rows)))
		rows = rows[:maxTopRows]
	}
	return tools.TextWithTrailer(renderUsage(rows, nodes, in.AllNamespaces, in.Containers), trailer(notes), "narrow with namespace or selector"), nil, nil
}

// maxTopRows is the most rows top shows. The metrics API doesn't page, so
// the cap applies after sorting: with sortBy, the heaviest are kept.
const maxTopRows = 500

func (s *Tools) metricsList(ctx context.Context, b *kube.Backend, gvr schema.GroupVersionResource, ns, name, selector string) ([]unstructured.Unstructured, error) {
	snap := b.Catalog.Snapshot()
	if _, ok := snap.Lookup(gvr); !ok {
		for _, f := range snap.Failed() {
			if f.GroupVersion == gvr.GroupVersion() {
				return nil, fmt.Errorf("metrics API is registered but failing: discovery of %s returned %s; check the metrics-server pods and its APIService (kubectl get apiservice v1beta1.metrics.k8s.io)", f.GroupVersion, f.Err)
			}
		}
		return nil, errNoMetrics
	}
	res := b.Dynamic.Resource(gvr)
	var ri dynamic.ResourceInterface = res
	if ns != "" {
		ri = res.Namespace(ns)
	}
	if name != "" {
		obj, err := ri.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("metrics for %s %q: %w", gvr.Resource, name, err)
		}
		return []unstructured.Unstructured{*obj}, nil
	}
	list, err := ri.List(ctx, metav1.ListOptions{LabelSelector: selector})
	if err != nil {
		return nil, fmt.Errorf("metrics for %s: %w", gvr.Resource, b.Explain(err))
	}
	return list.Items, nil
}

func (s *Tools) topPods(ctx context.Context, b *kube.Backend, name string, in topInput) ([]usageRow, error) {
	ns := cmp.Or(in.Namespace, b.Namespace)
	if in.AllNamespaces {
		ns = ""
	}
	items, err := s.metricsList(ctx, b, podMetricsGVR, ns, name, in.Selector)
	if err != nil {
		return nil, err
	}
	var rows []usageRow
	for _, item := range items {
		containers, _, _ := unstructured.NestedSlice(item.Object, "containers")
		var total usageRow
		total.namespace, total.name = item.GetNamespace(), item.GetName()
		for _, c := range containers {
			m, _ := c.(map[string]any)
			cpu, mem := usage(m)
			if in.Containers {
				cname, _ := m["name"].(string)
				rows = append(rows, usageRow{namespace: item.GetNamespace(), pod: item.GetName(), name: cname, cpu: cpu, mem: mem})
				continue
			}
			total.cpu.Add(cpu)
			total.mem.Add(mem)
		}
		if !in.Containers {
			rows = append(rows, total)
		}
	}
	return rows, nil
}

func (s *Tools) topNodes(ctx context.Context, b *kube.Backend, name, selector string) ([]usageRow, []string, error) {
	items, err := s.metricsList(ctx, b, nodeMetricsGVR, "", name, selector)
	if err != nil {
		return nil, nil, err
	}
	allocatable := map[string]map[string]any{}
	var notes []string
	if list, err := b.Dynamic.Resource(nodesGVR).List(ctx, metav1.ListOptions{LabelSelector: selector}); err != nil {
		notes = append(notes, fmt.Sprintf("CPU%% and Memory%% are <unknown>: listing nodes failed: %s", shortErr(b.Explain(err))))
	} else {
		for _, n := range list.Items {
			a, _, _ := unstructured.NestedMap(n.Object, "status", "allocatable")
			allocatable[n.GetName()] = a
		}
	}
	rows := make([]usageRow, 0, len(items))
	for _, item := range items {
		m, _ := item.Object["usage"].(map[string]any)
		cpu, mem := quantity(m["cpu"]), quantity(m["memory"])
		row := usageRow{name: item.GetName(), cpu: cpu, mem: mem, cpuPct: "<unknown>", memPct: "<unknown>"}
		if a, ok := allocatable[item.GetName()]; ok {
			allocCPU, allocMem := quantity(a["cpu"]), quantity(a["memory"])
			row.cpuPct = percent(cpu.MilliValue(), allocCPU.MilliValue())
			row.memPct = percent(mem.Value(), allocMem.Value())
		}
		rows = append(rows, row)
	}
	return rows, notes, nil
}

func usage(container map[string]any) (resource.Quantity, resource.Quantity) {
	u, _ := container["usage"].(map[string]any)
	return quantity(u["cpu"]), quantity(u["memory"])
}

func quantity(v any) resource.Quantity {
	s, _ := v.(string)
	q, err := resource.ParseQuantity(s)
	if err != nil {
		return resource.Quantity{}
	}
	return q
}

func percent(used, total int64) string {
	if total <= 0 {
		return "<unknown>"
	}
	return fmt.Sprintf("%d%%", used*100/total)
}

func sortUsage(rows []usageRow, by string) {
	switch by {
	case "cpu":
		slices.SortStableFunc(rows, func(a, b usageRow) int { return b.cpu.Cmp(a.cpu) })
	case "memory":
		slices.SortStableFunc(rows, func(a, b usageRow) int { return b.mem.Cmp(a.mem) })
	}
}

func renderUsage(rows []usageRow, nodes, allNamespaces, containers bool) string {
	var t metav1.Table
	col := func(names ...string) {
		for _, n := range names {
			t.ColumnDefinitions = append(t.ColumnDefinitions, metav1.TableColumnDefinition{Name: n})
		}
	}
	switch {
	case nodes:
		col("Name", "CPU(cores)", "CPU%", "Memory(bytes)", "Memory%")
	case containers:
		if allNamespaces {
			col("Namespace")
		}
		col("Pod", "Name", "CPU(cores)", "Memory(bytes)")
	default:
		if allNamespaces {
			col("Namespace")
		}
		col("Name", "CPU(cores)", "Memory(bytes)")
	}
	for _, r := range rows {
		cpu := fmt.Sprintf("%dm", r.cpu.MilliValue())
		mem := fmt.Sprintf("%dMi", r.mem.Value()/(1024*1024))
		var cells []any
		switch {
		case nodes:
			cells = []any{r.name, cpu, r.cpuPct, mem, r.memPct}
		case containers:
			cells = []any{r.pod, r.name, cpu, mem}
		default:
			cells = []any{r.name, cpu, mem}
		}
		if !nodes && allNamespaces {
			cells = append([]any{r.namespace}, cells...)
		}
		t.Rows = append(t.Rows, metav1.TableRow{Cells: cells})
	}
	return output.Table(&t, output.TableOptions{})
}
