package registry

import (
	"context"
	"maps"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/tools/cache"
)

// hintPage is how many objects one list request for hints fetches.
const hintPage = 100

// hintSet keeps what the registry needs from each object of one resource
// (CRDs or APIServices), parsed, keyed by name and resourceVersion. Full
// objects (CRDs carry whole OpenAPI schemas) are fetched only when new or
// changed, then dropped: steady-state memory is the parsed facts alone.
type hintSet[T any] struct {
	gvr     schema.GroupVersionResource
	parse   func(runtime.Object) (T, bool)
	entries map[string]hintEntry[T]
	// lister is the metadata-only watch cache once it runs; nil while the
	// registry polls.
	lister cache.GenericLister
}

type hintEntry[T any] struct {
	rv    string
	facts T
	ok    bool // parse succeeded
}

func newHintSet[T any](gvr schema.GroupVersionResource, parse func(runtime.Object) (T, bool)) *hintSet[T] {
	return &hintSet[T]{gvr: gvr, parse: parse, entries: map[string]hintEntry[T]{}}
}

// refresh brings the set up to date and returns the parsed facts. With a
// watch cache it fetches only objects whose resourceVersion changed;
// without one it lists everything. Forbidden or failed requests keep what
// it had. Callers hold the registry's refreshMu.
func (h *hintSet[T]) refresh(ctx context.Context, dyn dynamic.Interface) ([]T, error) {
	if dyn == nil {
		return nil, nil
	}
	var err error
	if h.lister != nil {
		err = h.sync(ctx, dyn)
	} else {
		err = h.relist(ctx, dyn)
	}
	out := make([]T, 0, len(h.entries))
	// In name order, so what's logged about the facts is deterministic.
	for _, name := range slices.Sorted(maps.Keys(h.entries)) {
		if e := h.entries[name]; e.ok {
			out = append(out, e.facts)
		}
	}
	return out, err
}

// stale reports whether the watch cache holds objects that differ from the
// entries, by name or resourceVersion.
func (h *hintSet[T]) stale() bool {
	if h.lister == nil {
		return false
	}
	objs, err := h.lister.List(labels.Everything())
	if err != nil {
		return true
	}
	if len(objs) != len(h.entries) {
		return true
	}
	for _, o := range objs {
		m, ok := o.(*metav1.PartialObjectMetadata)
		if !ok {
			continue
		}
		if e, ok := h.entries[m.Name]; !ok || e.rv != m.ResourceVersion {
			return true
		}
	}
	return false
}

// sync fetches the objects the watch cache shows as new or changed.
func (h *hintSet[T]) sync(ctx context.Context, dyn dynamic.Interface) error {
	objs, err := h.lister.List(labels.Everything())
	if err != nil {
		return err
	}
	seen := make(map[string]bool, len(objs))
	var firstErr error
	for _, o := range objs {
		m, ok := o.(*metav1.PartialObjectMetadata)
		if !ok {
			continue
		}
		seen[m.Name] = true
		if e, ok := h.entries[m.Name]; ok && e.rv == m.ResourceVersion {
			continue
		}
		u, err := dyn.Resource(h.gvr).Get(ctx, m.Name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			delete(h.entries, m.Name)
		case err != nil:
			if firstErr == nil {
				firstErr = err
			}
		default:
			h.store(u)
		}
	}
	for name := range h.entries {
		if !seen[name] {
			delete(h.entries, name)
		}
	}
	return firstErr
}

// relist replaces the set with a full, paginated list.
func (h *hintSet[T]) relist(ctx context.Context, dyn dynamic.Interface) error {
	fresh := map[string]hintEntry[T]{}
	opts := metav1.ListOptions{Limit: hintPage}
	for {
		list, err := dyn.Resource(h.gvr).List(ctx, opts)
		if err != nil {
			return err
		}
		for i := range list.Items {
			u := &list.Items[i]
			facts, ok := h.parse(u)
			fresh[u.GetName()] = hintEntry[T]{rv: u.GetResourceVersion(), facts: facts, ok: ok}
		}
		if opts.Continue = list.GetContinue(); opts.Continue == "" {
			break
		}
	}
	h.entries = fresh
	return nil
}

func (h *hintSet[T]) store(u *unstructured.Unstructured) {
	facts, ok := h.parse(u)
	h.entries[u.GetName()] = hintEntry[T]{rv: u.GetResourceVersion(), facts: facts, ok: ok}
}
