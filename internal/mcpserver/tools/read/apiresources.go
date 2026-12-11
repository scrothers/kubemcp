package read

import (
	"context"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/output"
	"github.com/scrothers/kubemcp/internal/registry"
)

const apiResourcesDescription = "Like `kubectl api-resources`: the resource types the cluster serves right now, " +
	"including CRDs and aggregated APIs. -o wide adds verbs, categories and where each kind comes from."

type apiResourcesInput struct {
	Context    string   `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	APIGroup   string   `json:"apiGroup,omitempty" jsonschema:"--api-group: only this group; core for the core group"`
	Namespaced *bool    `json:"namespaced,omitempty" jsonschema:"--namespaced: true for namespaced kinds only, false for cluster-scoped only"`
	Verbs      []string `json:"verbs,omitempty" jsonschema:"--verbs: only kinds supporting all of these verbs"`
	Output     string   `json:"output,omitempty" jsonschema:"-o: wide or name"`
}

func (s *Tools) apiResources(ctx context.Context, _ *mcp.CallToolRequest, in apiResourcesInput) (*mcp.CallToolResult, any, error) {
	b, err := s.Clusters.Backend(ctx, in.Context)
	if err != nil {
		return nil, nil, err
	}
	format, err := output.ParseFormat(in.Output, output.FormatTable, output.FormatWide, output.FormatName)
	if err != nil {
		return nil, nil, err
	}
	snap := b.Catalog.Snapshot()
	body := apiResourcesBody(snap, in, format)
	if failed := snap.Failed(); len(failed) > 0 {
		// As kubectl reports it; kinds of these groups are as last seen.
		parts := make([]string, 0, len(failed))
		for _, f := range failed {
			parts = append(parts, f.GroupVersion.String()+": "+f.Err)
		}
		body += "error: unable to retrieve the complete list of server APIs: " + strings.Join(parts, ", ") +
			" (kinds of these group-versions are from the last successful discovery)\n"
	}
	return tools.Text(body), nil, nil
}

func apiResourcesBody(snap *registry.Snapshot, in apiResourcesInput, format output.Format) string {
	var kinds []registry.Kind
	for _, k := range snap.Kinds() {
		if k.Preferred && matchesAPIResourceFilter(k, in) {
			kinds = append(kinds, k)
		}
	}
	if len(kinds) == 0 {
		return "No resources found.\n"
	}

	if format == output.FormatName {
		var out strings.Builder
		for _, k := range kinds {
			out.WriteString(k.Resource)
			if k.GVK.Group != "" {
				out.WriteString("." + k.GVK.Group)
			}
			out.WriteString("\n")
		}
		return out.String()
	}

	wide := format == output.FormatWide
	cols := []metav1.TableColumnDefinition{{Name: "Name"}, {Name: "ShortNames"}, {Name: "APIVersion"}, {Name: "Namespaced"}, {Name: "Kind"}}
	if wide {
		cols = append(cols, metav1.TableColumnDefinition{Name: "Verbs"}, metav1.TableColumnDefinition{Name: "Categories"}, metav1.TableColumnDefinition{Name: "Source"})
	}
	t := metav1.Table{ColumnDefinitions: cols}
	for _, k := range kinds {
		cells := []any{k.Resource, strings.Join(k.ShortNames, ","), k.GVK.GroupVersion().String(), k.Namespaced, k.GVK.Kind}
		if wide {
			cells = append(cells, strings.Join(k.Verbs, ","), strings.Join(k.Categories, ","), k.Source.String())
		}
		t.Rows = append(t.Rows, metav1.TableRow{Cells: cells})
	}
	return output.Table(&t, output.TableOptions{})
}

func matchesAPIResourceFilter(k registry.Kind, in apiResourcesInput) bool {
	if in.APIGroup != "" && in.APIGroup != k.GroupDisplay() {
		return false
	}
	if in.Namespaced != nil && *in.Namespaced != k.Namespaced {
		return false
	}
	for _, v := range in.Verbs {
		if !slices.Contains(k.Verbs, v) {
			return false
		}
	}
	return true
}
