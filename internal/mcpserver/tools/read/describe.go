package read

import (
	"context"
	"encoding/base64"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/output"
	"github.com/scrothers/kubemcp/internal/registry"
)

const (
	maxDescribed       = 20
	describeEventLimit = 20
)

const describeDescription = "Like `kubectl describe`: a readable summary of one or more objects of any kind: " +
	"metadata, owners and the objects it owns (a Deployment's ReplicaSets and pods; for a custom resource, what its " +
	"operator created), spec and status fields, conditions, container states for pods, and the object's recent " +
	"events. resource takes kubectl's forms: `pod web-1`, `deploy/web`, or a TYPE with a selector."

// DescribeInput is the describe tool's input.
type DescribeInput struct {
	Context       string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource      string `json:"resource" jsonschema:"kubectl describe arguments: TYPE [NAME...] or TYPE/NAME..."`
	Namespace     string `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	AllNamespaces bool   `json:"allNamespaces,omitempty" jsonschema:"-A: across all namespaces (with a TYPE and no names)"`
	Selector      string `json:"selector,omitempty" jsonschema:"-l: label selector (with a TYPE and no names)"`
}

// Describe is the describe tool: kubectl describe for any kind.
func (s *Tools) Describe(ctx context.Context, _ *mcp.CallToolRequest, in DescribeInput) (*mcp.CallToolResult, any, error) {
	b, targets, err := s.Clusters.ResolveTargets(ctx, in.Context, in.Resource)
	if err != nil {
		return nil, nil, err
	}
	var (
		objs     []*unstructured.Unstructured
		kinds    []registry.Kind
		problems []string
		unseen   int64 // items the lists left on the server
		atLeast  bool  // a list had more, but not how many
	)
	for _, t := range targets {
		base := kube.Query{Backend: b, Kind: t.Kind, Namespace: kube.NamespaceFor(b, t.Kind, in.Namespace, in.AllNamespaces), LabelSelector: in.Selector, Limit: maxDescribed + 1}
		for _, q := range t.Queries(base) {
			if q.Name != "" {
				obj, err := q.Get(ctx)
				if err != nil {
					problems = append(problems, "Error: "+err.Error())
					continue
				}
				objs, kinds = append(objs, obj), append(kinds, t.Kind)
				continue
			}
			list, err := q.List(ctx)
			if err != nil {
				problems = append(problems, "Error: "+err.Error())
				continue
			}
			if list.GetContinue() != "" {
				if n := list.GetRemainingItemCount(); n != nil {
					unseen += *n
				} else {
					atLeast = true
				}
			}
			for i := range list.Items {
				objs, kinds = append(objs, &list.Items[i]), append(kinds, t.Kind)
			}
		}
	}
	if len(objs) == 0 && len(problems) > 0 {
		return nil, nil, fmt.Errorf("%s", strings.Join(problems, "\n"))
	}
	if len(objs) == 0 {
		return tools.Text("No resources found."), nil, nil
	}

	var out strings.Builder
	tree := newOwnerTree(b, s.Now())
	shown := objs[:min(len(objs), maxDescribed)]
	events := fetchEvents(ctx, b, shown)
	for i, obj := range shown {
		if i > 0 {
			out.WriteString("\n\n")
		}
		out.WriteString(s.describeObject(ctx, b, tree, kinds[i], obj, events[i]))
	}
	notes := tree.trailer()
	if hidden := int64(max(len(objs)-maxDescribed, 0)) + unseen; hidden > 0 || atLeast {
		count := strconv.FormatInt(hidden, 10)
		if atLeast {
			count = "at least " + count
		}
		notes = append(notes, fmt.Sprintf("… %s more not shown (describe shows %d); narrow with a name or selector.", count, maxDescribed))
	}
	return tools.WithLinks(tools.TextWithTrailer(out.String(), trailer(notes, problems), "describe fewer objects: give a name or a narrower selector"),
		tools.ObjectLinks(b, kinds, objs[:min(len(objs), maxDescribed)])), nil, nil
}

// describeObject renders one object kubectl-describe style.
func (s *Tools) describeObject(ctx context.Context, b *kube.Backend, tree *ownerTree, k registry.Kind, obj *unstructured.Unstructured, events eventResult) string {
	var w describeWriter
	now := s.Now()
	w.field(0, "Name", obj.GetName())
	if ns := obj.GetNamespace(); ns != "" {
		w.field(0, "Namespace", ns)
	}
	w.field(0, "Kind", fmt.Sprintf("%s (%s)", obj.GetKind(), obj.GetAPIVersion()))
	w.field(0, "URI", kube.ObjectURI(b, k, obj.GetNamespace(), obj.GetName()))
	w.mapField("Labels", obj.GetLabels())
	ann := obj.GetAnnotations()
	delete(ann, "kubectl.kubernetes.io/last-applied-configuration")
	w.mapField("Annotations", ann)
	created := obj.GetCreationTimestamp().Time
	w.field(0, "Created", fmt.Sprintf("%s (%s ago)", created.UTC().Format(time.RFC3339), kube.Age(created, now)))
	if ts := obj.GetDeletionTimestamp(); ts != nil {
		w.field(0, "Deleting", fmt.Sprintf("since %s ago", kube.Age(ts.Time, now)))
	}
	for _, o := range obj.GetOwnerReferences() {
		label := "Owned By"
		if o.Controller != nil && *o.Controller {
			label = "Controlled By"
		}
		w.field(0, label, o.Kind+"/"+o.Name)
	}
	if f := obj.GetFinalizers(); len(f) > 0 {
		w.field(0, "Finalizers", strings.Join(f, ", "))
	}
	tree.describe(ctx, &w, k, obj)

	switch {
	case k.GVK.Group == "" && k.GVK.Kind == "Secret":
		describeSecret(&w, obj)
	case k.GVK.Group == "" && k.GVK.Kind == "Pod":
		w.scalars("Spec", obj.Object["spec"])
		describePodContainers(&w, obj, now)
		w.scalars("Status", obj.Object["status"])
	default:
		w.scalars("Spec", obj.Object["spec"])
		w.scalars("Status", obj.Object["status"])
	}
	describeConditions(&w, obj, now)
	describeEvents(&w, obj, events, now)
	return w.String()
}

// describeWriter builds kubectl-describe-style aligned "Key: value" lines.
type describeWriter struct{ b strings.Builder }

// Writes go to a strings.Builder, which never fails.
func (w *describeWriter) write(s string)                 { w.b.WriteString(s) }
func (w *describeWriter) printf(format string, a ...any) { fmt.Fprintf(&w.b, format, a...) }
func (w *describeWriter) String() string                 { return w.b.String() }

const describeKeyWidth = 14

func (w *describeWriter) field(indent int, key, value string) {
	pad := strings.Repeat("  ", indent)
	label := key + ":"
	w.printf("%s%-*s%s\n", pad, max(describeKeyWidth-len(pad), len(label)+1), label, value)
}

func (w *describeWriter) mapField(key string, m map[string]string) {
	if len(m) == 0 {
		w.field(0, key, "<none>")
		return
	}
	for i, k := range slices.Sorted(maps.Keys(m)) {
		label := key
		if i > 0 {
			label = ""
		}
		line := k + "=" + m[k]
		if len(line) > 200 {
			line = line[:200] + "…"
		}
		if label == "" {
			w.printf("%-*s%s\n", describeKeyWidth, "", line)
		} else {
			w.field(0, label, line)
		}
	}
}

// scalars writes a section of an object's top-level scalar fields and
// sizes of its lists and maps, enough to orient without dumping YAML.
func (w *describeWriter) scalars(title string, v any) {
	m, ok := v.(map[string]any)
	if !ok || len(m) == 0 {
		return
	}
	var lines []string
	for _, key := range slices.Sorted(maps.Keys(m)) {
		switch val := m[key].(type) {
		case map[string]any:
			if key == "conditions" {
				continue
			}
			lines = append(lines, fmt.Sprintf("%s: {%d fields}", key, len(val)))
		case []any:
			if key == "conditions" || key == "containers" || key == "containerStatuses" || key == "initContainers" || key == "initContainerStatuses" {
				continue
			}
			lines = append(lines, fmt.Sprintf("%s: [%d items]", key, len(val)))
		default:
			lines = append(lines, key+": "+output.Cell(val))
		}
	}
	if len(lines) == 0 {
		return
	}
	w.write(title + ":\n")
	for _, l := range lines {
		w.write("  " + l + "\n")
	}
}

func describeSecret(w *describeWriter, obj *unstructured.Unstructured) {
	typ, _, _ := unstructured.NestedString(obj.Object, "type")
	w.field(0, "Type", typ)
	data, _, _ := unstructured.NestedMap(obj.Object, "data")
	w.write("Data:\n")
	if len(data) == 0 {
		w.write("  <none>\n")
	}
	for _, k := range slices.Sorted(maps.Keys(data)) {
		s, _ := data[k].(string)
		n := base64.StdEncoding.DecodedLen(len(s)) - strings.Count(s[max(0, len(s)-2):], "=")
		w.printf("  %s: %d bytes\n", k, n)
	}
}

func describePodContainers(w *describeWriter, obj *unstructured.Unstructured, now time.Time) {
	for _, group := range []struct{ title, spec, status string }{
		{"Init Containers", "initContainers", "initContainerStatuses"},
		{"Containers", "containers", "containerStatuses"},
		{"Ephemeral Containers", "ephemeralContainers", "ephemeralContainerStatuses"},
	} {
		specs, _, _ := unstructured.NestedSlice(obj.Object, "spec", group.spec)
		if len(specs) == 0 {
			continue
		}
		statuses := map[string]map[string]any{}
		raw, _, _ := unstructured.NestedSlice(obj.Object, "status", group.status)
		for _, r := range raw {
			if st, ok := r.(map[string]any); ok {
				name, _ := st["name"].(string)
				statuses[name] = st
			}
		}
		w.write(group.title + ":\n")
		for _, r := range specs {
			c, ok := r.(map[string]any)
			if !ok {
				continue
			}
			name, _ := c["name"].(string)
			image, _ := c["image"].(string)
			w.write("  " + name + ":\n")
			w.field(2, "Image", image)
			st := statuses[name]
			if st == nil {
				w.field(2, "State", "<unknown>")
				continue
			}
			w.field(2, "State", containerState(st["state"], now))
			if last := containerState(st["lastState"], now); last != "<none>" {
				w.field(2, "Last State", last)
			}
			w.field(2, "Ready", output.Cell(st["ready"]))
			w.field(2, "Restarts", output.Cell(st["restartCount"]))
		}
	}
}

// containerState summarizes a ContainerState: "Running (since 5m)",
// "Waiting: CrashLoopBackOff", "Terminated: Error (exit 1, 2m ago)".
func containerState(v any, now time.Time) string {
	m, _ := v.(map[string]any)
	if r, ok := m["running"].(map[string]any); ok {
		return "Running (started " + timeAgo(r["startedAt"], now) + ")"
	}
	if wt, ok := m["waiting"].(map[string]any); ok {
		return withMessage("Waiting: "+output.Cell(wt["reason"]), wt["message"])
	}
	if t, ok := m["terminated"].(map[string]any); ok {
		s := fmt.Sprintf("Terminated: %s (exit %s, finished %s)", output.Cell(t["reason"]), output.Cell(t["exitCode"]), timeAgo(t["finishedAt"], now))
		return withMessage(s, t["message"])
	}
	return "<none>"
}

func withMessage(s string, msg any) string {
	if m, ok := msg.(string); ok && m != "" {
		return s + ": " + output.Cell(m)
	}
	return s
}

func timeAgo(v any, now time.Time) string {
	s, _ := v.(string)
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return "<unknown>"
	}
	return kube.Age(t, now) + " ago"
}

func describeConditions(w *describeWriter, obj *unstructured.Unstructured, now time.Time) {
	conds, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	if len(conds) == 0 {
		return
	}
	t := metav1.Table{ColumnDefinitions: []metav1.TableColumnDefinition{
		{Name: "Type"}, {Name: "Status"}, {Name: "Reason"}, {Name: "Age"}, {Name: "Message"},
	}}
	for _, r := range conds {
		c, ok := r.(map[string]any)
		if !ok {
			continue
		}
		ago := "<unknown>"
		if s, ok := c["lastTransitionTime"].(string); ok {
			if ts, err := time.Parse(time.RFC3339, s); err == nil {
				ago = kube.Age(ts, now)
			}
		}
		t.Rows = append(t.Rows, metav1.TableRow{Cells: []any{c["type"], c["status"], c["reason"], ago, c["message"]}})
	}
	w.write("Conditions:\n" + indentLines(output.Table(&t, output.TableOptions{}), "  "))
}

// eventResult is the events listed for one described object.
type eventResult struct {
	items []unstructured.Unstructured
	err   error
}

// fetchEvents lists each object's events, a few at a time, so a describe
// of many objects doesn't wait on one list after another. The results are
// in the objects' order.
func fetchEvents(ctx context.Context, b *kube.Backend, objs []*unstructured.Unstructured) []eventResult {
	results := make([]eventResult, len(objs))
	sem := make(chan struct{}, treeParallel)
	var wg sync.WaitGroup
	for i, obj := range objs {
		if obj.GetUID() == "" {
			continue
		}
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			list, err := b.Dynamic.Resource(eventsGVR).Namespace(obj.GetNamespace()).List(ctx, metav1.ListOptions{
				FieldSelector: "involvedObject.uid=" + string(obj.GetUID()),
			})
			if err != nil {
				results[i].err = err
				return
			}
			results[i].items = list.Items
		})
	}
	wg.Wait()
	return results
}

func describeEvents(w *describeWriter, obj *unstructured.Unstructured, ev eventResult, now time.Time) {
	switch {
	case obj.GetUID() == "":
		w.write("Events:        <none>\n")
	case ev.err != nil:
		w.write("Events:        <unavailable: " + ev.err.Error() + ">\n")
	case len(ev.items) == 0:
		w.write("Events:        <none>\n")
	default:
		w.write("Events:\n" + indentLines(renderEvents(ev.items, describeEventLimit, false, now), "  "))
	}
}

func indentLines(s, pad string) string {
	lines := strings.SplitAfter(s, "\n")
	var b strings.Builder
	for _, l := range lines {
		if l != "" {
			b.WriteString(pad + l)
		}
	}
	return b.String()
}
