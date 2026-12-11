package read

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/registry"
	"github.com/scrothers/kubemcp/internal/resolve"
	"github.com/scrothers/kubemcp/internal/schema"
)

const (
	defaultExplainDepth = 1
	recursiveDepth      = 6
	schemaPendingNote   = "No OpenAPI schema is published for this CRD yet; a newly installed CRD's schema appears a few seconds after the kind does. Retry shortly."
)

const explainDescription = "Like `kubectl explain`: describe a resource's fields from the schema the cluster " +
	"publishes, for built-ins and CRDs alike. resource is RESOURCE[.FIELD...], e.g. `deploy.spec.strategy` " +
	"or `certificates.cert-manager.io.spec.issuerRef`."

type explainInput struct {
	Context          string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource         string `json:"resource" jsonschema:"RESOURCE[.FIELD...], e.g. pods.spec.containers"`
	APIVersion       string `json:"apiVersion,omitempty" jsonschema:"--api-version: group/version to explain, e.g. apps/v1"`
	Recursive        bool   `json:"recursive,omitempty" jsonschema:"--recursive: show nested fields (bounded at 6 levels)"`
	Depth            int    `json:"depth,omitempty" jsonschema:"levels of fields to show (default 1; recursive means 6)"`
	FullDescriptions bool   `json:"fullDescriptions,omitempty" jsonschema:"show nested field descriptions in full instead of their first sentence"`
}

func (s *Tools) explain(ctx context.Context, _ *mcp.CallToolRequest, in explainInput) (*mcp.CallToolResult, any, error) {
	b, err := s.Clusters.Backend(ctx, in.Context)
	if err != nil {
		return nil, nil, err
	}
	k, fieldPath, err := s.explainTarget(b, in.Resource, in.APIVersion)
	if err != nil {
		return nil, nil, err
	}

	header := kindHeader(b, k)
	if b.Schemas == nil {
		return tools.Text(header + "\nNo schema source configured."), nil, nil
	}
	sch, err := b.Schemas.Lookup(ctx, k.GVK)
	if errors.Is(err, schema.ErrNotPublished) {
		if k.Source == registry.SourceCRD {
			// kube-apiserver publishes a new CRD's OpenAPI a second or so
			// after discovery starts serving it.
			return tools.Text(header + "\n" + schemaPendingNote), nil, nil
		}
		return tools.Text(header + "\nThe cluster publishes no OpenAPI schema for this kind."), nil, nil
	}
	if err != nil {
		return nil, nil, err
	}

	depth := cmp.Or(in.Depth, defaultExplainDepth)
	if in.Recursive {
		depth = recursiveDepth
	}
	out, err := sch.Render(schema.RenderOptions{
		Path:             fieldPath,
		Depth:            min(depth, recursiveDepth),
		FullDescriptions: in.FullDescriptions,
	})
	if err != nil {
		return nil, nil, err
	}
	return tools.Text(header + "\n" + out), nil, nil
}

// explainTarget splits RESOURCE[.FIELD...] into a kind and a field path.
// Without apiVersion the longest dotted prefix that names a kind wins, so
// group-qualified names like certificates.cert-manager.io.spec work.
func (s *Tools) explainTarget(b *kube.Backend, arg, apiVersion string) (registry.Kind, string, error) {
	snap := b.Catalog.Snapshot()
	if snap.Len() == 0 {
		return registry.Kind{}, "", fmt.Errorf("context %q: API discovery has not succeeded yet; retry shortly", b.Name)
	}
	parts := strings.Split(strings.TrimSpace(arg), ".")

	if apiVersion != "" {
		gv, err := k8sschema.ParseGroupVersion(apiVersion)
		if err != nil {
			return registry.Kind{}, "", fmt.Errorf("apiVersion: %w", err)
		}
		q := parts[0] + "." + gv.Version
		if gv.Group != "" {
			q += "." + gv.Group
		}
		k, err := resolve.Kind(snap, q)
		if err != nil {
			return registry.Kind{}, "", err
		}
		return k, strings.Join(parts[1:], "."), nil
	}

	// The error for the bare first segment carries the useful suggestions.
	var lastErr error
	for i := len(parts); i >= 1; i-- {
		k, err := resolve.Kind(snap, strings.Join(parts[:i], "."))
		if err == nil {
			return k, strings.Join(parts[i:], "."), nil
		}
		if errors.Is(err, resolve.ErrAmbiguous) {
			return registry.Kind{}, "", err
		}
		lastErr = err
	}
	return registry.Kind{}, "", lastErr
}

// kindHeader summarizes what the registry knows about a kind.
func kindHeader(be *kube.Backend, k registry.Kind) string {
	scope := "cluster-scoped"
	if k.Namespaced {
		scope = "namespaced"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "RESOURCE: %s (%s, %s)\n", k.Resource, scope, k.Source)
	fmt.Fprintf(&b, "VERBS:    %s\n", strings.Join(k.Verbs, ", "))
	if len(k.ShortNames) > 0 {
		fmt.Fprintf(&b, "SHORT:    %s\n", strings.Join(k.ShortNames, ", "))
	}
	if len(k.Subresources) > 0 {
		fmt.Fprintf(&b, "SUBRES:   %s\n", strings.Join(k.Subresources, ", "))
	}
	if len(k.PrinterColumns) > 0 {
		fmt.Fprintf(&b, "COLUMNS:  %s\n", strings.Join(k.PrinterColumns, ", "))
	}
	if k.Source == registry.SourceCRD {
		fmt.Fprintf(&b, "CRD:      %s/crds/%s\n", kube.ContextURI(be.Name), k.GVR().GroupResource())
	}
	return b.String()
}
