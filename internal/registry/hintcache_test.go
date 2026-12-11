package registry

import (
	"errors"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/cache"
)

func crdAt(rv string) *unstructured.Unstructured {
	u := widgetCRD(true)
	u.SetResourceVersion(rv)
	return u
}

func TestHintSet(t *testing.T) {
	t.Parallel()
	dyn := newFakeDynamic(crdAt("1"))
	gets := 0
	dyn.PrependReactor("get", "customresourcedefinitions", func(k8stesting.Action) (bool, runtime.Object, error) {
		gets++
		return false, nil, nil
	})
	h := newHintSet(crdGVR, parseCRD)

	// Without a watch cache: a full list.
	facts, err := h.refresh(t.Context(), dyn)
	if err != nil || len(facts) != 1 || facts[0].info.PrinterColumns["v1"][0] != "Color" {
		t.Fatalf("relist = %+v, %v", facts, err)
	}

	// With one: only changed objects are fetched.
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	h.lister = cache.NewGenericLister(idx, crdGVR.GroupResource())
	if err := idx.Add(partial(crdAt("1"))); err != nil {
		t.Fatal(err)
	}
	if _, err := h.refresh(t.Context(), dyn); err != nil || gets != 0 {
		t.Errorf("unchanged: %d gets, err %v", gets, err)
	}
	if err := idx.Update(partial(crdAt("2"))); err != nil {
		t.Fatal(err)
	}
	if _, err := h.refresh(t.Context(), dyn); err != nil || gets != 1 {
		t.Errorf("changed: %d gets, err %v", gets, err)
	}

	// Gone from the cache: dropped. Gone from the server: dropped too.
	ghost := crdAt("5")
	ghost.SetName("ghosts.example.com")
	if err := idx.Add(partial(ghost)); err != nil {
		t.Fatal(err)
	}
	if err := idx.Delete(partial(crdAt("2"))); err != nil {
		t.Fatal(err)
	}
	if facts, err := h.refresh(t.Context(), dyn); err != nil || len(facts) != 0 || len(h.entries) != 0 {
		t.Errorf("after deletes = %+v, %v (entries %v)", facts, err, h.entries)
	}
}

func TestHintSetKeepsHintsOnFailure(t *testing.T) {
	t.Parallel()
	dyn := newFakeDynamic(crdAt("1"))
	h := newHintSet(crdGVR, parseCRD)
	idx := cache.NewIndexer(cache.MetaNamespaceKeyFunc, cache.Indexers{})
	h.lister = cache.NewGenericLister(idx, crdGVR.GroupResource())

	// A failed fetch keeps what it had and reports the error.
	h.entries["widgets.example.com"] = hintEntry[crdFacts]{rv: "0", ok: true}
	if err := idx.Add(partial(crdAt("3"))); err != nil {
		t.Fatal(err)
	}
	dyn.PrependReactor("get", "customresourcedefinitions", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("boom")
	})
	if facts, err := h.refresh(t.Context(), dyn); err == nil || len(facts) != 1 {
		t.Errorf("failed fetch = %+v, %v", facts, err)
	}

	// A failed list keeps what it had too; no client, no hints.
	h.lister = nil
	dyn.PrependReactor("list", "customresourcedefinitions", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("boom")
	})
	if facts, err := h.refresh(t.Context(), dyn); err == nil || len(facts) != 1 {
		t.Errorf("failed list = %+v, %v", facts, err)
	}
	if facts, err := h.refresh(t.Context(), nil); err != nil || facts != nil {
		t.Errorf("nil client = %+v, %v", facts, err)
	}
}
