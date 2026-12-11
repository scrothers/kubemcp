package tools

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/manifest"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/registry"
)

// FieldManager is the server-side apply field manager kubemcp writes as.
const FieldManager = "kubemcp"

// ManifestInput is the input of the tools that take a manifest: diff and
// apply.
type ManifestInput struct {
	Context   string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Manifest  string `json:"manifest" jsonschema:"the YAML or JSON manifest, as kubectl -f would read it"`
	Namespace string `json:"namespace,omitempty" jsonschema:"-n: namespace for objects that don't set one; must match those that do"`
	Force     bool   `json:"forceConflicts,omitempty" jsonschema:"--force-conflicts: take ownership of fields another manager owns"`
}

// ManifestItem is one manifest object resolved against a backend.
type ManifestItem struct {
	Obj  *unstructured.Unstructured
	Kind registry.Kind
	Err  error
}

// Ref names the item as kubectl does, TYPE/NAME.
func (it ManifestItem) Ref() string {
	if it.Err != nil && it.Kind.Resource == "" {
		return strings.ToLower(it.Obj.GetKind()) + "/" + it.Obj.GetName()
	}
	return kube.KindRef(it.Kind) + "/" + it.Obj.GetName()
}

// Query addresses the item's object on b.
func (it ManifestItem) Query(b *kube.Backend) kube.Query {
	return kube.Query{Backend: b, Kind: it.Kind, Namespace: it.Obj.GetNamespace(), Name: it.Obj.GetName()}
}

// ManifestItems parses a manifest and resolves each object's kind and
// namespace the way kubectl does. Per-object failures are kept on the item
// so the rest of the manifest still applies.
func (s *Base) ManifestItems(ctx context.Context, in ManifestInput, verb string) (*kube.Backend, []ManifestItem, error) {
	b, err := s.Clusters.Backend(ctx, in.Context)
	if err != nil {
		return nil, nil, err
	}
	objs, err := manifest.Parse(in.Manifest)
	if err != nil {
		return nil, nil, err
	}
	snap := b.Catalog.Snapshot()
	if snap.Len() == 0 {
		return nil, nil, fmt.Errorf("context %q: API discovery has not succeeded yet; retry shortly", b.Name)
	}
	// Namespaces and CRDs first, so objects that need them can follow.
	slices.SortStableFunc(objs, func(a, b *unstructured.Unstructured) int { return applyRank(a) - applyRank(b) })

	defaultNS := cmp.Or(in.Namespace, b.Namespace)
	sawCRD := false
	items := make([]ManifestItem, 0, len(objs))
	for _, obj := range objs {
		it := ManifestItem{Obj: obj}
		unstructured.RemoveNestedField(obj.Object, "metadata", "managedFields")
		k, ok := snap.ForGVK(obj.GroupVersionKind())
		switch {
		case !ok:
			it.Err = fmt.Errorf("no matches for kind %q in version %q", obj.GetKind(), obj.GetAPIVersion())
			if snap.Failing(obj.GroupVersionKind().GroupVersion()) {
				it.Err = fmt.Errorf("%w\n  (%s)", it.Err, snap.FailureNote())
			}
			if sawCRD {
				it.Err = fmt.Errorf("%w; a CRD in this manifest may not be served yet: retry in a few seconds", it.Err)
			}
		case !k.Supports(verb):
			it.Kind, it.Err = k, fmt.Errorf("%s does not support %s", k.Resource, verb)
		case !k.Namespaced:
			it.Kind = k
			obj.SetNamespace("")
		case obj.GetNamespace() != "" && in.Namespace != "" && obj.GetNamespace() != in.Namespace:
			it.Kind, it.Err = k, fmt.Errorf("the namespace from the provided object %q does not match the namespace %q", obj.GetNamespace(), in.Namespace)
		default:
			it.Kind = k
			obj.SetNamespace(cmp.Or(obj.GetNamespace(), defaultNS))
		}
		sawCRD = sawCRD || applyRank(obj) == 1
		items = append(items, it)
	}
	return b, items, nil
}

func applyRank(u *unstructured.Unstructured) int {
	switch u.GroupVersionKind().GroupKind().String() {
	case "Namespace":
		return 0
	case "CustomResourceDefinition.apiextensions.k8s.io":
		return 1
	default:
		return 2
	}
}

// LiveObject fetches the object's current state; found is false if it
// doesn't exist yet.
func LiveObject(ctx context.Context, b *kube.Backend, it ManifestItem) (live *unstructured.Unstructured, found bool, err error) {
	q := it.Query(b)
	live, err = q.Client().Get(ctx, q.Name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		return nil, false, nil
	case err != nil:
		return nil, false, q.WrapErr(err)
	}
	return live, true, nil
}

// ServerApply server-side applies the item as FieldManager, explaining
// conflicts with other field managers.
func ServerApply(ctx context.Context, b *kube.Backend, it ManifestItem, force, dryRun bool) (*unstructured.Unstructured, error) {
	opts := metav1.ApplyOptions{FieldManager: FieldManager, Force: force}
	if dryRun {
		opts.DryRun = []string{metav1.DryRunAll}
	}
	q := it.Query(b)
	got, err := q.Client().Apply(ctx, q.Name, it.Obj, opts)
	if apierrors.IsConflict(err) {
		return nil, fmt.Errorf("%w\n  (another field manager owns these fields; set forceConflicts to take them over)", err)
	}
	if err != nil {
		return nil, err
	}
	return got, nil
}

// Normalized drops the fields that change on every write without the
// object itself changing.
func Normalized(u *unstructured.Unstructured) map[string]any {
	c := u.DeepCopy()
	for _, f := range []string{"managedFields", "resourceVersion", "generation", "uid", "creationTimestamp"} {
		unstructured.RemoveNestedField(c.Object, "metadata", f)
	}
	return c.Object
}
