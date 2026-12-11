package registry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	metadatafake "k8s.io/client-go/metadata/fake"
	k8stesting "k8s.io/client-go/testing"
)

const waitTimeout = 2 * time.Second

// fakeDiscovery is a mutable Discoverer.
type fakeDiscovery struct {
	mu    sync.Mutex
	d     discovered
	err   error
	calls int
}

func (f *fakeDiscovery) ServerGroupsAndResources() ([]*metav1.APIGroup, []*metav1.APIResourceList, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	return f.d.groups, f.d.lists, f.err
}

func (f *fakeDiscovery) set(d discovered, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.d, f.err = d, err
}

func (f *fakeDiscovery) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func coreOnly() discovered {
	return discovered{
		groups: []*metav1.APIGroup{group("", "v1")},
		lists:  []*metav1.APIResourceList{list("v1", res("pods", "Pod", true, "list"))},
	}
}

func withWidgets() discovered {
	d := coreOnly()
	d.groups = append(d.groups, group("example.com", "v1"))
	d.lists = append(d.lists, list("example.com/v1", res("widgets", "Widget", true, "list")))
	return d
}

func widgetCRD(established bool) *unstructured.Unstructured {
	status := "False"
	if established {
		status = "True"
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1",
		"kind":       "CustomResourceDefinition",
		"metadata":   map[string]any{"name": "widgets.example.com"},
		"spec": map[string]any{
			"group": "example.com",
			"names": map[string]any{"plural": "widgets", "kind": "Widget"},
			"versions": []any{
				map[string]any{
					"name": "v1", "served": true,
					"additionalPrinterColumns": []any{map[string]any{"name": "Color"}},
					"schema": map[string]any{"openAPIV3Schema": map[string]any{"properties": map[string]any{
						"spec": map[string]any{"properties": map[string]any{"size": map[string]any{}, "color": map[string]any{}}},
					}}},
				},
				map[string]any{"name": "v0", "served": false},
			},
		},
		"status": map[string]any{"conditions": []any{map[string]any{"type": "Established", "status": status}}},
	}}
}

func newFakeDynamic(objs ...runtime.Object) *dynamicfake.FakeDynamicClient {
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		crdGVR:        "CustomResourceDefinitionList",
		apiServiceGVR: "APIServiceList",
	}, objs...)
}

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// startRegistry runs a registry with fast timings until the test ends.
func newFakeMeta(objs ...*unstructured.Unstructured) *metadatafake.FakeMetadataClient {
	scheme := metadatafake.NewTestScheme()
	if err := metav1.AddMetaToScheme(scheme); err != nil {
		panic(err)
	}
	pom := make([]runtime.Object, 0, len(objs))
	for _, o := range objs {
		pom = append(pom, partial(o))
	}
	return metadatafake.NewSimpleMetadataClient(scheme, pom...)
}

// partial is o's metadata, as the metadata client sees it.
func partial(o *unstructured.Unstructured) *metav1.PartialObjectMetadata {
	return &metav1.PartialObjectMetadata{
		TypeMeta:   metav1.TypeMeta{APIVersion: o.GetAPIVersion(), Kind: o.GetKind()},
		ObjectMeta: metav1.ObjectMeta{Name: o.GetName(), ResourceVersion: o.GetResourceVersion()},
	}
}

func startRegistry(t *testing.T, disc Discoverer, dyn *dynamicfake.FakeDynamicClient, meta *metadatafake.FakeMetadataClient) *Registry {
	t.Helper()
	r := New("test", disc, dyn,
		WithMetadata(meta),
		WithLogger(quietLogger()),
		WithDebounce(5*time.Millisecond, 50*time.Millisecond),
		WithResync(time.Hour, 10*time.Millisecond),
		WithRetry(5*time.Millisecond))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run() = %v", err)
		}
	})
	select {
	case <-r.Ready():
	case <-time.After(waitTimeout):
		t.Fatal("registry never became ready")
	}
	return r
}

// waitForKind waits until the snapshot serves gvr.
func waitForKind(t *testing.T, r *Registry, gvr schema.GroupVersionResource) Kind {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for time.Now().Before(deadline) {
		if k, ok := r.Snapshot().Lookup(gvr); ok {
			return k
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("kind %v never appeared", gvr)
	return Kind{}
}

var widgetsGVR = schema.GroupVersionResource{Group: "example.com", Version: "v1", Resource: "widgets"}

func TestRunPicksUpNewCRD(t *testing.T) {
	t.Parallel()
	disc := &fakeDiscovery{d: coreOnly()}
	dyn, meta := newFakeDynamic(), newFakeMeta()
	r := startRegistry(t, disc, dyn, meta)
	waitFor(t, "the watches", r.watching)

	if r.Snapshot().Len() != 1 || r.Snapshot().Generation != 1 {
		t.Fatalf("initial snapshot Len/Generation = %d/%d, want 1/1", r.Snapshot().Len(), r.Snapshot().Generation)
	}
	changes, cancel := r.Subscribe()
	t.Cleanup(cancel)

	disc.set(withWidgets(), nil)
	if _, err := dyn.Resource(crdGVR).Create(t.Context(), widgetCRD(true), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create CRD: %v", err)
	}
	if _, err := meta.Resource(crdGVR).(metadatafake.MetadataClient).CreateFake(partial(widgetCRD(true)), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create CRD: %v", err)
	}

	select {
	case ch := <-changes:
		if len(ch.Added) != 1 || ch.Added[0].GVR() != widgetsGVR {
			t.Fatalf("Added = %v, want widgets", ch.Added)
		}
		w := ch.Added[0]
		if w.Source != SourceCRD || len(w.PrinterColumns) != 1 || w.PrinterColumns[0] != "Color" {
			t.Errorf("widget Source/PrinterColumns = %v/%v, want crd/[Color]", w.Source, w.PrinterColumns)
		}
		if len(w.SpecFields) != 2 || w.SpecFields[0] != "color" {
			t.Errorf("widget SpecFields = %v, want [color size]", w.SpecFields)
		}
	case <-time.After(waitTimeout):
		t.Fatal("no change published after CRD creation")
	}
}

func TestRunRetriesEstablishedCRDMissingFromDiscovery(t *testing.T) {
	t.Parallel()
	disc := &fakeDiscovery{d: coreOnly()}
	r := startRegistry(t, disc, newFakeDynamic(widgetCRD(true)), newFakeMeta(widgetCRD(true)))

	if _, ok := r.Snapshot().Lookup(widgetsGVR); ok {
		t.Fatal("widgets present before discovery served them")
	}
	// No CRD event follows: only the retry can pick this up.
	disc.set(withWidgets(), nil)
	waitForKind(t, r, widgetsGVR)
}

func TestRunPollsWhenWatchForbidden(t *testing.T) {
	t.Parallel()
	meta := newFakeMeta()
	meta.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{}, "", errors.New("rbac"))
	})
	dyn := newFakeDynamic()
	disc := &fakeDiscovery{d: coreOnly()}
	r := startRegistry(t, disc, dyn, meta)

	if r.watching() {
		t.Fatal("watching despite forbidden list")
	}
	disc.set(withWidgets(), nil)
	waitForKind(t, r, widgetsGVR)
}

func TestRunDebouncesKicks(t *testing.T) {
	t.Parallel()
	disc := &fakeDiscovery{d: coreOnly()}
	r := New("test", disc, newFakeDynamic(), WithLogger(quietLogger()),
		WithDebounce(20*time.Millisecond, time.Second), WithResync(time.Hour, time.Hour))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	<-r.Ready()

	start := disc.callCount()
	for range 10 {
		r.Kick()
		time.Sleep(time.Millisecond)
	}
	deadline := time.Now().Add(waitTimeout)
	for disc.callCount() == start && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(40 * time.Millisecond) // two more debounce windows: nothing else may fire
	if got := disc.callCount() - start; got != 1 {
		t.Errorf("discovery calls after 10 kicks = %d, want 1", got)
	}
}

func TestRefreshFailures(t *testing.T) {
	t.Parallel()
	disc := &fakeDiscovery{d: withWidgets()}
	r := New("test", disc, nil, WithLogger(quietLogger()), WithRetry(time.Hour))
	if _, err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh() = %v", err)
	}
	gen := r.Snapshot().Generation

	disc.set(discovered{}, errors.New("connection refused"))
	ch, err := r.Refresh(t.Context())
	if err == nil {
		t.Fatal("Refresh() error = nil on total failure")
	}
	if ch.Snapshot.Generation != gen || r.Snapshot().Len() != 2 {
		t.Errorf("total failure replaced the snapshot")
	}

	partial := &discovery.ErrGroupDiscoveryFailed{Groups: map[schema.GroupVersion]error{widgetsGVR.GroupVersion(): errors.New("503")}}
	disc.set(coreOnly(), partial)
	if _, err := r.Refresh(t.Context()); err != nil {
		t.Fatalf("Refresh() = %v on partial failure, want nil", err)
	}
	if _, ok := r.Snapshot().Lookup(widgetsGVR); !ok {
		t.Error("partial failure dropped widgets")
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := r.Refresh(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Refresh(canceled) = %v, want context.Canceled", err)
	}
}

func TestRefreshTracksFailedGroups(t *testing.T) {
	t.Parallel()
	disc := &fakeDiscovery{d: coreOnly()}
	r := New("test", disc, nil, WithLogger(quietLogger()))
	first, _ := r.Refresh(t.Context())
	changes, cancel := r.Subscribe()
	defer cancel()

	metrics := schema.GroupVersion{Group: "metrics.k8s.io", Version: "v1beta1"}
	disc.set(coreOnly(), &discovery.ErrGroupDiscoveryFailed{Groups: map[schema.GroupVersion]error{metrics: errors.New("503 unavailable")}})
	ch, err := r.Refresh(t.Context())
	if err != nil || !ch.Empty() {
		t.Fatalf("Refresh() = %+v, %v; want no change of kinds", ch, err)
	}
	failed := r.Snapshot().Failed()
	if len(failed) != 1 || failed[0].GroupVersion != metrics || failed[0].Err != "503 unavailable" {
		t.Errorf("Failed() = %+v", failed)
	}
	if r.Snapshot().Generation != first.Snapshot.Generation {
		t.Errorf("generation moved on a failure-only change")
	}
	if c := <-changes; !c.FailuresChanged || !c.Empty() {
		t.Errorf("failure change = %+v, want FailuresChanged and no kinds", c)
	}

	disc.set(coreOnly(), nil)
	if _, err := r.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	if failed := r.Snapshot().Failed(); len(failed) != 0 {
		t.Errorf("Failed() after recovery = %+v", failed)
	}
	if c := <-changes; !c.FailuresChanged {
		t.Errorf("recovery not published: %+v", c)
	}
}

func TestNewSnapshotWithFailures(t *testing.T) {
	t.Parallel()
	gv := schema.GroupVersion{Group: "b.io", Version: "v1"}
	s := NewSnapshotWithFailures(1, map[schema.GroupVersion]error{gv: errors.New("x"), {Group: "a.io", Version: "v1"}: errors.New("y")})
	if f := s.Failed(); len(f) != 2 || f[0].GroupVersion.Group != "a.io" || f[1].Err != "x" {
		t.Errorf("Failed() = %+v", f)
	}
	if f := NewSnapshot(1).Failed(); len(f) != 0 {
		t.Errorf("Failed() of a plain snapshot = %+v", f)
	}
}

func TestRefreshUnchangedKeepsGeneration(t *testing.T) {
	t.Parallel()
	r := New("test", &fakeDiscovery{d: coreOnly()}, nil, WithLogger(quietLogger()))
	first, _ := r.Refresh(t.Context())
	second, err := r.Refresh(t.Context())
	if err != nil || !second.Empty() || second.Snapshot != first.Snapshot {
		t.Errorf("second Refresh() = %+v, %v; want empty change on same snapshot", second, err)
	}
	if r.Name() != "test" {
		t.Errorf("Name() = %q", r.Name())
	}
}

func TestSubscribeCoalescesAndCancels(t *testing.T) {
	t.Parallel()
	r := New("test", nil, nil)
	ch, cancel := r.Subscribe()

	s1 := newSnapshot(nil, 1, testTime)
	s2 := newSnapshot(nil, 2, testTime)
	r.publish(Change{Snapshot: s1})
	r.publish(Change{Snapshot: s2})
	if got := <-ch; got.Snapshot != s2 {
		t.Errorf("received generation %d, want latest (2)", got.Snapshot.Generation)
	}

	cancel()
	r.publish(Change{Snapshot: s1})
	select {
	case got := <-ch:
		t.Errorf("received %v after cancel", got)
	default:
	}
}

func TestParseCRD(t *testing.T) {
	t.Parallel()
	f, ok := parseCRD(widgetCRD(false))
	if !ok || f.established || len(f.served) != 1 || f.served[0] != "v1" {
		t.Errorf("parseCRD() = %+v, %v", f, ok)
	}
	if _, ok := parseCRD(&unstructured.Unstructured{Object: map[string]any{}}); ok {
		t.Error("parseCRD(empty) ok")
	}
	if _, ok := parseCRD(&metav1.Status{}); ok {
		t.Error("parseCRD(non-unstructured) ok")
	}
}

func TestParseAPIService(t *testing.T) {
	t.Parallel()
	svc := func(spec map[string]any) *unstructured.Unstructured {
		return &unstructured.Unstructured{Object: map[string]any{"spec": spec}}
	}
	tests := []struct {
		name   string
		obj    runtime.Object
		wantOK bool
	}{
		{"external", svc(map[string]any{"group": "metrics.k8s.io", "version": "v1beta1", "service": map[string]any{"name": "ms"}}), true},
		{"local", svc(map[string]any{"group": "apps", "version": "v1", "service": nil}), false},
		{"no version", svc(map[string]any{"group": "x", "service": map[string]any{}}), false},
		{"wrong type", &metav1.Status{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if _, ok := parseAPIService(tt.obj); ok != tt.wantOK {
				t.Errorf("parseAPIService() ok = %v, want %v", ok, tt.wantOK)
			}
		})
	}
}

// waitFor polls cond until it holds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func gadgetCRD() *unstructured.Unstructured {
	u := widgetCRD(true)
	u.SetName("gadgets.example.com")
	if err := unstructured.SetNestedField(u.Object, "gadgets", "spec", "names", "plural"); err != nil {
		panic(err)
	}
	return u
}

func TestRefreshRetryBudgetResetsForNewMissingKinds(t *testing.T) {
	t.Parallel()
	dyn := newFakeDynamic(widgetCRD(true))
	r := New("test", &fakeDiscovery{d: coreOnly()}, dyn, WithLogger(quietLogger()), WithRetry(time.Hour))
	for range maxRetries + 2 {
		if _, err := r.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if r.retries != maxRetries {
		t.Fatalf("retries = %d, want the budget (%d) spent", r.retries, maxRetries)
	}
	if _, err := dyn.Resource(crdGVR).Create(t.Context(), gadgetCRD(), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	if r.retries != 1 {
		t.Errorf("retries = %d after a new missing kind, want a fresh budget (1)", r.retries)
	}
}

func TestRefreshAllGroupsFailedIsFailure(t *testing.T) {
	t.Parallel()
	disc := &fakeDiscovery{}
	disc.set(discovered{}, &discovery.ErrGroupDiscoveryFailed{Groups: map[schema.GroupVersion]error{{Version: "v1"}: errors.New("503")}})
	r := New("test", disc, nil, WithLogger(quietLogger()), WithRetry(time.Hour))
	r.started = true
	if _, err := r.Refresh(t.Context()); err == nil {
		t.Fatal("Refresh() = nil when every group failed")
	}
	if st := r.Status(); st.State != StateFailed || st.LastError == nil {
		t.Errorf("Status() = %+v, want failed with an error", st)
	}
	if r.retries != 1 {
		t.Errorf("retries = %d, want one scheduled", r.retries)
	}
}

func TestRunTwiceDoesNotPanic(t *testing.T) {
	t.Parallel()
	r := New("test", &fakeDiscovery{d: coreOnly()}, nil, WithLogger(quietLogger()))
	for range 2 {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- r.Run(ctx) }()
		<-r.Ready()
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run() = %v", err)
		}
	}
}

func TestStartWatchesSkipsInitialList(t *testing.T) {
	t.Parallel()
	meta := newFakeMeta(widgetCRD(true))
	dyn := newFakeDynamic(widgetCRD(true))
	r := New("test", &fakeDiscovery{d: coreOnly()}, dyn, WithMetadata(meta), WithLogger(quietLogger()))
	if _, err := r.Refresh(t.Context()); err != nil { // the discovery Run does first
		t.Fatal(err)
	}
	r.startWatches(t.Context())
	if !r.watching() {
		t.Fatal("not watching")
	}
	if len(r.kick) != 0 {
		t.Error("initial list kicked a second discovery")
	}
}

func TestStartWatchesKicksForChangeBeforeWatch(t *testing.T) {
	t.Parallel()
	meta := newFakeMeta(widgetCRD(true))
	r := New("test", &fakeDiscovery{d: coreOnly()}, newFakeDynamic(), WithMetadata(meta), WithLogger(quietLogger()))
	if _, err := r.Refresh(t.Context()); err != nil { // hints saw no CRDs
		t.Fatal(err)
	}
	r.startWatches(t.Context())
	if len(r.kick) != 1 {
		t.Error("a CRD created before the watch started wasn't kicked")
	}
}

func TestStartWatchesStopsInformersThatDontSync(t *testing.T) {
	t.Parallel()
	meta := newFakeMeta()
	var lists atomic.Int32
	release := make(chan struct{})
	meta.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
		if lists.Add(1) <= 2 {
			return false, nil, nil // the probes succeed
		}
		<-release // the informers' lists hang past the sync timeout
		return false, nil, nil
	})
	r := New("test", &fakeDiscovery{d: coreOnly()}, newFakeDynamic(), WithMetadata(meta),
		WithLogger(quietLogger()), WithSyncTimeout(50*time.Millisecond))
	r.startWatches(t.Context())
	if r.watching() {
		t.Fatal("watching with informers that never synced")
	}
	close(release)
	if _, err := meta.Resource(crdGVR).(metadatafake.MetadataClient).CreateFake(partial(widgetCRD(true)), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // long enough for a stray informer to deliver
	if len(r.kick) != 0 {
		t.Error("an informer abandoned at the sync timeout kept kicking")
	}
}

func TestPublishMergesUndeliveredChanges(t *testing.T) {
	t.Parallel()
	r := New("test", nil, nil)
	ch, cancel := r.Subscribe()
	defer cancel()

	a := Kind{GVK: schema.GroupVersionKind{Group: "a.io", Version: "v1", Kind: "A"}, Resource: "as"}
	b := Kind{GVK: schema.GroupVersionKind{Group: "b.io", Version: "v1", Kind: "B"}, Resource: "bs"}
	s2 := newSnapshot(nil, 2, testTime)
	r.publish(Change{Added: []Kind{a}, Snapshot: newSnapshot(nil, 1, testTime)})
	r.publish(Change{Removed: []Kind{b}, FailuresChanged: true, Snapshot: s2})
	got := <-ch
	if len(got.Added) != 1 || got.Added[0].Key() != a.Key() || len(got.Removed) != 1 || got.Removed[0].Key() != b.Key() {
		t.Errorf("merged change = %+v, want Added a and Removed b", got)
	}
	if got.Snapshot != s2 || !got.FailuresChanged {
		t.Errorf("merged Snapshot/FailuresChanged = %v/%v, want newest and true", got.Snapshot.Generation, got.FailuresChanged)
	}
}
