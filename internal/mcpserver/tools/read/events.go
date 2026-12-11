package read

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/output"
)

const defaultEventsLimit = 50

const eventsDescription = "Like `kubectl events`: recent events, oldest first, optionally about one object " +
	"(--for pod/web-1) or of certain types (--types Warning). Usually the fastest way to see why something isn't working."

var eventsGVR = schema.GroupVersionResource{Version: "v1", Resource: "events"}

// EventsInput is the events tool's input.
type EventsInput struct {
	Context       string   `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Namespace     string   `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	AllNamespaces bool     `json:"allNamespaces,omitempty" jsonschema:"-A: events from all namespaces"`
	For           string   `json:"for,omitempty" jsonschema:"--for: only events about this object, as TYPE/NAME, e.g. pod/web-1 or deploy/web"`
	Types         []string `json:"types,omitempty" jsonschema:"--types: only these event types, e.g. Warning"`
	Limit         int      `json:"limit,omitempty" jsonschema:"most recent events to show (default 50)"`
}

// Events is the events tool: kubectl events.
func (s *Tools) Events(ctx context.Context, _ *mcp.CallToolRequest, in EventsInput) (*mcp.CallToolResult, any, error) {
	if in.Limit < 0 {
		return nil, nil, fmt.Errorf("%w: limit must not be negative", kube.ErrArgs)
	}
	b, err := s.Clusters.Backend(ctx, in.Context)
	if err != nil {
		return nil, nil, err
	}
	var selectors []string
	if in.For != "" {
		kind, name, ok := strings.Cut(in.For, "/")
		if !ok || kind == "" || name == "" {
			return nil, nil, fmt.Errorf("for must be TYPE/NAME, got %q", in.For)
		}
		_, k, err := s.Clusters.Resolve(ctx, in.Context, kind)
		if err != nil {
			return nil, nil, err
		}
		selectors = append(selectors, "involvedObject.kind="+k.GVK.Kind, "involvedObject.name="+name)
	}
	if len(in.Types) == 1 {
		selectors = append(selectors, "type="+in.Types[0])
	}
	ns := cmp.Or(in.Namespace, b.Namespace)
	if in.AllNamespaces {
		ns = ""
	}

	items, capped, err := kube.ListAll(ctx, b.Dynamic.Resource(eventsGVR).Namespace(ns), metav1.ListOptions{FieldSelector: strings.Join(selectors, ",")}, maxEvents)
	if err != nil {
		return nil, nil, fmt.Errorf("list events: %w", b.Explain(err))
	}
	if len(in.Types) > 1 {
		items = slices.DeleteFunc(items, func(e unstructured.Unstructured) bool {
			typ, _, _ := unstructured.NestedString(e.Object, "type")
			return !slices.Contains(in.Types, typ)
		})
	}
	if len(items) == 0 {
		return tools.Text("No events found" + kube.ScopeSuffix(ns, in.AllNamespaces) + "."), nil, nil
	}
	limit := cmp.Or(in.Limit, defaultEventsLimit)
	var notes []string
	if len(items) > limit {
		notes = append(notes, fmt.Sprintf("Showing the newest %d of %d events; raise limit to see more.", limit, len(items)))
	}
	if capped {
		notes = append(notes, fmt.Sprintf("Only the first %d events were read; newer ones may be missing. Narrow with for, types or namespace.", maxEvents))
	}
	return tools.TextWithTrailer(renderEvents(items, limit, ns == "", s.Now()), trailer(notes), "lower limit, or narrow with for, types or namespace"), nil, nil
}

// maxEvents is the most events the events tool reads.
const maxEvents = 5000

// renderEvents shows the most recent limit events, oldest first, in
// kubectl events' columns.
func renderEvents(items []unstructured.Unstructured, limit int, withNamespace bool, now time.Time) string {
	slices.SortStableFunc(items, func(a, b unstructured.Unstructured) int {
		return eventTime(a).Compare(eventTime(b))
	})
	if len(items) > limit {
		items = items[len(items)-limit:]
	}

	t := metav1.Table{ColumnDefinitions: []metav1.TableColumnDefinition{
		{Name: "Last Seen"}, {Name: "Type"}, {Name: "Reason"}, {Name: "Object"}, {Name: "Message"},
	}}
	for _, e := range items {
		kind, _, _ := unstructured.NestedString(e.Object, "involvedObject", "kind")
		name, _, _ := unstructured.NestedString(e.Object, "involvedObject", "name")
		typ, _, _ := unstructured.NestedString(e.Object, "type")
		reason, _, _ := unstructured.NestedString(e.Object, "reason")
		msg, _, _ := unstructured.NestedString(e.Object, "message")
		t.Rows = append(t.Rows, metav1.TableRow{
			Cells:  []any{lastSeen(e, now), typ, reason, strings.ToLower(kind) + "/" + name, msg},
			Object: kube.MetaObject(e.GetNamespace(), e.GetName()),
		})
	}
	return output.Table(&t, output.TableOptions{Namespace: withNamespace})
}

// lastSeen renders kubectl's "5m (x12 over 30m)" for repeated events.
func lastSeen(e unstructured.Unstructured, now time.Time) string {
	s := kube.Age(eventTime(e), now)
	n := eventCount(e)
	if n <= 1 {
		return s
	}
	first := e.GetCreationTimestamp().Time
	if ts, _, _ := unstructured.NestedString(e.Object, "firstTimestamp"); ts != "" {
		if t, err := time.Parse(time.RFC3339, ts); err == nil {
			first = t
		}
	}
	return fmt.Sprintf("%s (x%d over %s)", s, n, kube.Age(first, now))
}

// eventTime picks the best timestamp an event carries: core/v1 events set
// lastTimestamp, events.k8s.io-style ones set series or eventTime.
func eventTime(e unstructured.Unstructured) time.Time {
	for _, path := range [][]string{{"lastTimestamp"}, {"series", "lastObservedTime"}, {"eventTime"}} {
		if s, _, _ := unstructured.NestedString(e.Object, path...); s != "" {
			if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
				return t
			}
		}
	}
	return e.GetCreationTimestamp().Time
}

func eventCount(e unstructured.Unstructured) int64 {
	if n, _, _ := unstructured.NestedInt64(e.Object, "count"); n > 0 {
		return n
	}
	if n, _, _ := unstructured.NestedInt64(e.Object, "series", "count"); n > 0 {
		return n
	}
	return 1
}
