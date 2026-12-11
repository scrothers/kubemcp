package resources

import (
	"context"
	"fmt"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/registry"
	"github.com/scrothers/kubemcp/internal/resolve"
)

// crdTemplate addresses the CustomResourceDefinition behind a kind.
var crdTemplate = uriTemplate{
	"crd", "/crds/{kind}",
	"The CustomResourceDefinition that defines a kind, as cleaned YAML: its versions, full OpenAPI schema, " +
		"printer columns and status. kind is written as in kubectl: Certificate, certificates, cert, or " +
		"certificates.cert-manager.io. Only kinds defined by a CRD have one.",
}

// crdQuery resolves a kind to the query for the CRD that defines it.
func crdQuery(b *kube.Backend, kindQuery string) (kube.Query, error) {
	snap := b.Catalog.Snapshot()
	k, err := resolve.Kind(snap, kindQuery)
	if err != nil {
		return kube.Query{}, fmt.Errorf("context %q: %w", b.Name, err)
	}
	if k.Source != registry.SourceCRD {
		source := "built into the API server"
		if k.Source == registry.SourceAggregated {
			source = "served by an aggregated API server"
		}
		return kube.Query{}, fmt.Errorf("%w: %s is %s, not defined by a CRD; explain describes its fields", kube.ErrArgs, kube.KindRef(k), source)
	}
	crds, err := resolve.Kind(snap, "customresourcedefinitions.apiextensions.k8s.io")
	if err != nil {
		return kube.Query{}, fmt.Errorf("context %q: CustomResourceDefinitions are not served: %w", b.Name, err)
	}
	return kube.Query{Backend: b, Kind: crds, Name: k.GVR().GroupResource().String()}, nil
}

// readCRD serves the CRD behind a kind.
func (s *Server) readCRD(ctx context.Context, b *kube.Backend, kindQuery string) (string, string, error) {
	q, err := crdQuery(b, kindQuery)
	if err != nil {
		return "", "", err
	}
	return s.readObject(ctx, apiTarget{q: q})
}

// crdKinds lists the kinds defined by CRDs, as plural.group, for
// completion.
func crdKinds(snap *registry.Snapshot) []string {
	var out []string
	for _, k := range snap.Kinds() {
		if k.Source == registry.SourceCRD && k.Preferred {
			out = append(out, k.GVR().GroupResource().String())
		}
	}
	return out
}
