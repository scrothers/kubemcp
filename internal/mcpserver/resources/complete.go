package resources

import (
	"cmp"
	"context"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/registry"
)

// Complete lists the values of a resource template variable, given the
// template and the variables set so far.
func (s *Server) Complete(ctx context.Context, tmpl, arg string, args map[string]string) []string {
	switch arg {
	case "context":
		return s.Clusters.Names()
	case "since":
		return []string{"15m", "1h", "6h", "24h", "3d", "7d"}
	}
	b, err := s.Clusters.Backend(ctx, args["context"])
	if err != nil {
		return nil
	}
	snap := b.Catalog.Snapshot()
	gv := schema.GroupVersion{Group: args["group"], Version: args["version"]}
	if !strings.Contains(tmpl, "/apis/") {
		gv = schema.GroupVersion{Version: cmp.Or(args["version"], "v1")}
	}
	if arg == "kind" && strings.Contains(tmpl, "/crds/") {
		return crdKinds(snap)
	}
	switch arg {
	case "group":
		return kindFields(snap, func(k registry.Kind) string { return k.GVK.Group })
	case "version":
		return kindFields(snap, func(k registry.Kind) string {
			return cond(k.GVK.Group == gv.Group, k.GVK.Version)
		})
	case "resource":
		return resourceCompletions(snap, gv, tmpl)
	case "namespace":
		return kube.ListNames(ctx, b, schema.GroupVersionResource{Version: "v1", Resource: "namespaces"}, "")
	case "name":
		if k, ok := snap.Lookup(gv.WithResource(args["resource"])); ok && k.Supports("list") {
			return kube.ListNames(ctx, b, k.GVR(), cond(k.Namespaced, args["namespace"]))
		}
	case "subresource":
		if k, ok := snap.Lookup(gv.WithResource(args["resource"])); ok {
			return slices.DeleteFunc(slices.Clone(k.Subresources), func(sub string) bool {
				return !slices.Contains(readableSubresources, sub)
			})
		}
	case "container":
		return s.containerCompletions(ctx, b, args["namespace"], args["name"])
	}
	return nil
}

// cond returns v if ok, else "".
func cond(ok bool, v string) string {
	if ok {
		return v
	}
	return ""
}

// kindFields collects the non-empty values f returns over the snapshot.
func kindFields(snap *registry.Snapshot, f func(registry.Kind) string) []string {
	var out []string
	for _, k := range snap.Kinds() {
		if v := f(k); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// resourceCompletions offers the resources a template's path can name:
// namespaced ones under namespaces/{namespace}, cluster-scoped ones for a
// cluster-scoped object, and either for a list (all namespaces).
func resourceCompletions(snap *registry.Snapshot, gv schema.GroupVersion, tmpl string) []string {
	namespaced := strings.Contains(tmpl, "/namespaces/{namespace}/")
	object := strings.Contains(tmpl, "{resource}/{name}")
	return kindFields(snap, func(k registry.Kind) string {
		ok := k.GVK.GroupVersion() == gv && (k.Namespaced == namespaced || !namespaced && !object)
		return cond(ok, k.Resource)
	})
}

func (s *Server) containerCompletions(ctx context.Context, b *kube.Backend, namespace, pod string) []string {
	podKind, err := kube.ServedPods(b)
	if err != nil || pod == "" {
		return nil
	}
	obj, err := kube.Query{Backend: b, Kind: podKind, Namespace: cmp.Or(namespace, b.Namespace), Name: pod}.Get(ctx)
	if err != nil {
		return nil
	}
	return kube.ContainerNames(obj)
}
