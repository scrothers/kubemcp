package read

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/output"
	"github.com/scrothers/kubemcp/internal/registry"
)

const (
	defaultListLimit = 100
	maxListLimit     = 500
)

const getDescription = "Like `kubectl get`: display one or many resources of any kind the cluster serves, " +
	"built-in or custom. resource takes kubectl's argument forms: `pods`, `pods web-1 web-2`, " +
	"`deploy/web svc/web`, `pods,services`. Table output uses the server's own columns " +
	"(a CRD's printer columns included). yaml/json strip managedFields; Secret values are redacted. " +
	"jsonpath= and custom-columns= pick out just the fields you need, which is far smaller than yaml."

// GetInput is the get tool's input.
type GetInput struct {
	Context       string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource      string `json:"resource" jsonschema:"kubectl get arguments: TYPE[,TYPE...] [NAME...] or TYPE/NAME..."`
	Namespace     string `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	AllNamespaces bool   `json:"allNamespaces,omitempty" jsonschema:"-A: across all namespaces"`
	Selector      string `json:"selector,omitempty" jsonschema:"-l: label selector, e.g. app=web,tier!=db"`
	FieldSelector string `json:"fieldSelector,omitempty" jsonschema:"--field-selector, e.g. status.phase=Running"`
	Output        string `json:"output,omitempty" jsonschema:"-o: wide, name, yaml, json, jsonpath=TEMPLATE (e.g. {.items[*].spec.nodeName}) or custom-columns=NAME:.metadata.name,IMAGE:.spec.containers[*].image; omit for the default table"`
	Limit         int64  `json:"limit,omitempty" jsonschema:"--chunk-size: objects per page when listing (default 100, max 500)"`
	Continue      string `json:"continue,omitempty" jsonschema:"continue token from the previous page"`
}

// Get is the get tool: kubectl get for any kind.
func (s *Tools) Get(ctx context.Context, _ *mcp.CallToolRequest, in GetInput) (*mcp.CallToolResult, any, error) {
	tmplKind, tmpl, isTmpl := output.ParseTemplate(in.Output)
	format := output.FormatJSON // templates read the objects as JSON does
	if !isTmpl {
		var err error
		format, err = output.ParseFormat(in.Output, output.FormatTable,
			output.FormatTable, output.FormatWide, output.FormatName, output.FormatYAML, output.FormatJSON)
		if err != nil {
			return nil, nil, fmt.Errorf("%w, jsonpath=TEMPLATE or custom-columns=SPEC", err)
		}
	}
	b, targets, err := s.Clusters.ResolveTargets(ctx, in.Context, in.Resource)
	if err != nil {
		return nil, nil, err
	}
	hasNames := false
	for _, t := range targets {
		hasNames = hasNames || len(t.Names) > 0
		verb := "list"
		if len(t.Names) > 0 {
			verb = "get"
		}
		if !t.Kind.Supports(verb) {
			return nil, nil, fmt.Errorf("%s does not support %s", t.Kind.Resource, verb)
		}
	}
	if hasNames && (in.Selector != "" || in.FieldSelector != "") {
		return nil, nil, errors.New("names cannot be combined with a selector")
	}
	if in.Continue != "" && (len(targets) > 1 || hasNames) {
		return nil, nil, errors.New("continue applies to listing a single resource type")
	}

	base := kube.Query{
		Backend:       b,
		LabelSelector: in.Selector,
		FieldSelector: in.FieldSelector,
		Limit:         min(cmp.Or(in.Limit, defaultListLimit), maxListLimit),
		Continue:      in.Continue,
	}
	nsFor := func(k registry.Kind) string { return kube.NamespaceFor(b, k, in.Namespace, in.AllNamespaces) }

	var res *mcp.CallToolResult
	if isTmpl {
		res, _, err = s.getTemplate(ctx, base, targets, nsFor, tmplKind, tmpl)
	} else if format == output.FormatYAML || format == output.FormatJSON {
		res, _, err = s.getObjects(ctx, base, targets, nsFor, format)
	} else {
		res, _, err = s.getTables(ctx, base, targets, nsFor, format)
	}
	if err != nil {
		return nil, nil, err
	}
	var qs []kube.Query
	for _, t := range targets {
		base.Namespace = nsFor(t.Kind)
		qs = append(qs, t.Queries(base)...)
	}
	return tools.WithLinks(res, tools.QueryLinks(qs)), nil, nil
}

// getTables renders table, wide or name output. Per-name failures are
// reported after the output instead of aborting the call, like kubectl.
func (s *Tools) getTables(ctx context.Context, base kube.Query, targets []kube.Target, nsFor func(registry.Kind) string, format output.Format) (*mcp.CallToolResult, any, error) {
	var (
		sections []string
		problems []string
		more     []string
		anyRows  bool
		showNS   bool
	)
	for _, t := range targets {
		base.Namespace = nsFor(t.Kind)
		showNS = showNS || (t.Kind.Namespaced && base.Namespace == "")
		var merged *metav1.Table
		for _, q := range t.Queries(base) {
			tbl, err := q.Table(ctx, s.Now())
			if err != nil {
				problems = append(problems, "Error: "+err.Error())
				continue
			}
			if tbl.Continue != "" {
				more = append(more, moreLine(t.Kind, len(targets) > 1, tbl.Continue))
			}
			if merged == nil {
				merged = tbl
			} else {
				merged.Rows = append(merged.Rows, tbl.Rows...)
			}
		}
		if merged == nil || len(merged.Rows) == 0 {
			continue
		}
		anyRows = true
		sections = append(sections, kube.RenderSection(t.Kind, merged, format, len(targets) > 1, showNS && t.Kind.Namespaced))
	}

	if !anyRows && len(problems) > 0 {
		return nil, nil, errors.New(strings.Join(problems, "\n"))
	}
	var out strings.Builder
	if !anyRows {
		out.WriteString("No resources found" + kube.ScopeSuffix(base.Namespace, showNS) + ".\n")
	}
	out.WriteString(strings.Join(sections, "\n"))
	return tools.TextWithTrailer(out.String(), trailer(more, problems), getHint), nil, nil
}

// getHint is how to narrow a get whose output was cut.
const getHint = "lower limit and page with continue, or narrow with namespace, labelSelector or fieldSelector"

// moreLine says how to fetch the next page of a kind's list. With several
// kinds in one call, the next page is fetched for that kind alone.
func moreLine(k registry.Kind, several bool, next string) string {
	if several {
		return fmt.Sprintf("More %s: call again with resource=%s and continue=%s", k.Resource, kube.KindRef(k), next)
	}
	return "More results: call again with continue=" + next
}

// trailer joins the lines that must survive truncation.
func trailer(groups ...[]string) string {
	var lines []string
	for _, g := range groups {
		lines = append(lines, g...)
	}
	if len(lines) == 0 {
		return ""
	}
	return "\n" + strings.Join(lines, "\n") + "\n"
}

// collectObjects fetches the targets' objects, cleaned for output. A name
// that fails becomes a problem, unless every lookup failed; nexts are the
// continue tokens of the lists that have more, by kind.
func (s *Tools) collectObjects(ctx context.Context, base kube.Query, targets []kube.Target, nsFor func(registry.Kind) string) (items []any, problems []string, nexts []pageToken, err error) {
	for _, t := range targets {
		base.Namespace = nsFor(t.Kind)
		for _, q := range t.Queries(base) {
			if q.Name != "" {
				obj, err := q.Get(ctx)
				if err != nil {
					problems = append(problems, "Error: "+err.Error())
					continue
				}
				output.Clean(obj, s.RevealSecrets)
				items = append(items, obj.Object)
				continue
			}
			list, err := q.List(ctx)
			if err != nil {
				return nil, nil, nil, err
			}
			if c := list.GetContinue(); c != "" {
				nexts = append(nexts, pageToken{kind: t.Kind, token: c})
			}
			for i := range list.Items {
				output.Clean(&list.Items[i], s.RevealSecrets)
				items = append(items, list.Items[i].Object)
			}
		}
	}
	if len(items) == 0 && len(problems) > 0 {
		return nil, nil, nil, errors.New(strings.Join(problems, "\n"))
	}
	return items, problems, nexts, nil
}

// pageToken is the continue token of one kind's truncated list.
type pageToken struct {
	kind  registry.Kind
	token string
}

// moreLines says how to fetch each truncated list's next page.
func moreLines(nexts []pageToken, several bool) []string {
	lines := make([]string, 0, len(nexts))
	for _, n := range nexts {
		lines = append(lines, moreLine(n.kind, several, n.token))
	}
	return lines
}

// singleObject reports whether a get names exactly one object, which
// kubectl prints bare instead of in a List.
func singleObject(targets []kube.Target) bool {
	return len(targets) == 1 && len(targets[0].Names) == 1
}

// getObjects renders yaml or json: the object itself for a single name,
// otherwise a v1 List, as kubectl does. A name that fails is reported
// after the output, unless every lookup failed.
func (s *Tools) getObjects(ctx context.Context, base kube.Query, targets []kube.Target, nsFor func(registry.Kind) string, format output.Format) (*mcp.CallToolResult, any, error) {
	items, problems, nexts, err := s.collectObjects(ctx, base, targets, nsFor)
	if err != nil {
		return nil, nil, err
	}
	if singleObject(targets) {
		out, err := output.Encode(items[0], format)
		if err != nil {
			return nil, nil, err
		}
		return tools.TextWithTrailer(out, "", getHint), nil, nil
	}
	next := ""
	if len(nexts) == 1 && len(targets) == 1 {
		next = nexts[0].token
	}
	out, shown, err := encodeList(items, next, format, kube.MaxOutputBytes-len(trailer(problems))-256)
	if err != nil {
		return nil, nil, err
	}
	var notes, more []string
	if shown < len(items) {
		// The continue tokens point past every fetched item, so they can't
		// reach the dropped ones: don't offer them.
		notes = append(notes, fmt.Sprintf("# %d of %d items dropped to fit the output limit; lower limit (continue can't reach them), or narrow the query.", len(items)-shown, len(items)))
	} else {
		more = moreLines(nexts, len(targets) > 1)
	}
	return tools.TextWithTrailer(out, trailer(notes, more, problems), getHint), nil, nil
}

// encodeList encodes items as a v1 List within budget bytes, dropping
// items from the end, whole, until it fits. It returns how many it kept.
// The continue token is kept only when no item was dropped, since it
// points past all of them.
func encodeList(items []any, next string, format output.Format, budget int) (string, int, error) {
	n := len(items)
	for {
		meta := map[string]any{}
		if next != "" && n == len(items) {
			meta["continue"] = next
		}
		kept := items[:n]
		if kept == nil {
			kept = []any{}
		}
		out, err := output.Encode(map[string]any{"apiVersion": "v1", "kind": "List", "metadata": meta, "items": kept}, format)
		if err != nil || len(out) <= budget || n == 0 {
			return out, n, err
		}
		// Shrink in proportion to the overshoot, by at least one item.
		n = min(n-1, n*budget/len(out))
	}
}

// getTemplate renders jsonpath or custom-columns output. jsonpath runs on
// the object for a single name, otherwise on a v1 List, as kubectl does;
// custom-columns prints a row per object.
func (s *Tools) getTemplate(ctx context.Context, base kube.Query, targets []kube.Target, nsFor func(registry.Kind) string, kind, tmpl string) (*mcp.CallToolResult, any, error) {
	items, problems, nexts, err := s.collectObjects(ctx, base, targets, nsFor)
	if err != nil {
		return nil, nil, err
	}
	more := moreLines(nexts, len(targets) > 1)
	var out string
	switch {
	case kind == output.TemplateCustomColumns:
		out, err = output.CustomColumns(tmpl, items)
	case singleObject(targets):
		out, err = output.JSONPath(tmpl, items[0])
	default:
		if items == nil {
			items = []any{}
		}
		out, err = output.JSONPath(tmpl, map[string]any{"apiVersion": "v1", "kind": "List", "metadata": map[string]any{}, "items": items})
	}
	if err != nil {
		return nil, nil, err
	}
	if out != "" && !strings.HasSuffix(out, "\n") {
		out += "\n"
	}
	return tools.TextWithTrailer(out, trailer(more, problems), getHint), nil, nil
}
