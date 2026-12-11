package schema

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/openapi"
)

var widgetGVK = schema.GroupVersionKind{Group: "example.com", Version: "v1", Kind: "Widget"}

type fakeGV struct {
	url   string
	body  []byte
	err   error
	calls *atomic.Int32
}

func (g fakeGV) SchemaWithContext(context.Context, string) ([]byte, error) {
	g.calls.Add(1)
	return g.body, g.err
}

func (g fakeGV) ServerRelativeURL() string { return g.url }

type fakeClient struct {
	paths map[string]openapi.GroupVersionWithContext
	err   error
}

func (c *fakeClient) PathsWithContext(context.Context) (map[string]openapi.GroupVersionWithContext, error) {
	return c.paths, c.err
}

func widgetDoc(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "widgets.json"))
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	return b
}

func newWidgetCache(t *testing.T) (*Cache, *fakeClient, *atomic.Int32) {
	t.Helper()
	calls := &atomic.Int32{}
	client := &fakeClient{paths: map[string]openapi.GroupVersionWithContext{
		"apis/example.com/v1": fakeGV{url: "/openapi/v3/apis/example.com/v1?hash=A", body: widgetDoc(t), calls: calls},
	}}
	return New(client), client, calls
}

func TestLookupCachesByURL(t *testing.T) {
	t.Parallel()
	c, client, calls := newWidgetCache(t)

	for range 2 {
		if _, err := c.Lookup(t.Context(), widgetGVK); err != nil {
			t.Fatalf("Lookup() = %v", err)
		}
	}
	if calls.Load() != 1 {
		t.Errorf("fetches for same hash = %d, want 1", calls.Load())
	}

	client.paths["apis/example.com/v1"] = fakeGV{url: "/openapi/v3/apis/example.com/v1?hash=B", body: widgetDoc(t), calls: calls}
	if _, err := c.Lookup(t.Context(), widgetGVK); err != nil {
		t.Fatalf("Lookup() = %v", err)
	}
	if calls.Load() != 2 {
		t.Errorf("fetches after hash change = %d, want 2", calls.Load())
	}
}

func TestLookupErrors(t *testing.T) {
	t.Parallel()
	calls := &atomic.Int32{}
	tests := []struct {
		name    string
		client  *fakeClient
		gvk     schema.GroupVersionKind
		wantErr error
	}{
		{"paths fail", &fakeClient{err: errors.New("boom")}, widgetGVK, nil},
		{"no document", &fakeClient{paths: map[string]openapi.GroupVersionWithContext{}}, widgetGVK, ErrNotPublished},
		{"fetch fails", &fakeClient{paths: map[string]openapi.GroupVersionWithContext{
			"apis/example.com/v1": fakeGV{err: errors.New("503"), calls: calls},
		}}, widgetGVK, nil},
		{"bad json", &fakeClient{paths: map[string]openapi.GroupVersionWithContext{
			"apis/example.com/v1": fakeGV{body: []byte("{"), calls: calls},
		}}, widgetGVK, nil},
		{"kind absent", &fakeClient{paths: map[string]openapi.GroupVersionWithContext{
			"api/v1": fakeGV{body: []byte(`{"components":{"schemas":{"x":{"x-kubernetes-group-version-kind":[{"group":"","version":"v1","kind":"Other"}]},"y":"junk"}}}`), calls: calls},
		}}, schema.GroupVersionKind{Version: "v1", Kind: "Pod"}, ErrNotPublished},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := New(tt.client).Lookup(t.Context(), tt.gvk)
			if err == nil {
				t.Fatal("Lookup() error = nil")
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Errorf("Lookup() error = %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func TestRenderGolden(t *testing.T) {
	t.Parallel()
	c, _, _ := newWidgetCache(t)
	s, err := c.Lookup(t.Context(), widgetGVK)
	if err != nil {
		t.Fatalf("Lookup() = %v", err)
	}
	tests := []struct {
		golden string
		opts   RenderOptions
	}{
		{"root_depth1", RenderOptions{}},
		{"root_depth2", RenderOptions{Depth: 2}},
		{"spec_full", RenderOptions{Path: "spec", Depth: 3, FullDescriptions: true}},
		{"parts_recursive", RenderOptions{Path: "spec.parts", Depth: 3}},
		{"leaf", RenderOptions{Path: "spec.size"}},
	}
	for _, tt := range tests {
		t.Run(tt.golden, func(t *testing.T) {
			t.Parallel()
			got, err := s.Render(tt.opts)
			if err != nil {
				t.Fatalf("Render() = %v", err)
			}
			checkGolden(t, tt.golden, got)
		})
	}
}

func checkGolden(t *testing.T, name, got string) {
	t.Helper()
	path := filepath.Join("testdata", name+".golden")
	if os.Getenv("UPDATE_SNAPSHOTS") != "" {
		if err := os.WriteFile(path, []byte(got), 0o600); err != nil {
			t.Fatalf("write golden: %v", err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read golden (run with UPDATE_SNAPSHOTS=1): %v", err)
	}
	if got != string(want) {
		t.Errorf("Render() mismatch for %s\n--- got ---\n%s\n--- want ---\n%s", name, got, want)
	}
}

func TestRenderBadPath(t *testing.T) {
	t.Parallel()
	c, _, _ := newWidgetCache(t)
	s, _ := c.Lookup(t.Context(), widgetGVK)
	_, err := s.Render(RenderOptions{Path: "spec.nope.deeper"})
	if !errors.Is(err, ErrNoField) || !strings.Contains(err.Error(), "spec.nope") {
		t.Errorf("Render(bad path) = %v, want ErrNoField at spec.nope", err)
	}
}

func TestFirstSentence(t *testing.T) {
	t.Parallel()
	if got := firstSentence("One. Two."); got != "One." {
		t.Errorf("firstSentence = %q", got)
	}
	long := strings.Repeat("a", maxDescription+10)
	if got := []rune(firstSentence(long)); len(got) != maxDescription+1 {
		t.Errorf("firstSentence(long) has %d runes, want %d", len(got), maxDescription+1)
	}
}

// blockingGV holds SchemaWithContext until released, to overlap fetches.
type blockingGV struct {
	fakeGV
	release chan struct{}
}

func (g blockingGV) SchemaWithContext(ctx context.Context, ct string) ([]byte, error) {
	<-g.release
	return g.fakeGV.SchemaWithContext(ctx, ct)
}

func TestLookupSharesConcurrentFetch(t *testing.T) {
	t.Parallel()
	calls := &atomic.Int32{}
	release := make(chan struct{})
	client := &fakeClient{paths: map[string]openapi.GroupVersionWithContext{
		"apis/example.com/v1": blockingGV{fakeGV{url: "/openapi/v3/apis/example.com/v1?hash=A", body: widgetDoc(t), calls: calls}, release},
	}}
	c := New(client)
	const n = 8
	errs := make(chan error, n)
	for range n {
		go func() {
			_, err := c.Lookup(t.Context(), widgetGVK)
			errs <- err
		}()
	}
	// Let every lookup reach the fetch, then release the one download.
	for {
		c.mu.Lock()
		started := len(c.inflight) == 1
		c.mu.Unlock()
		if started {
			break
		}
		runtime.Gosched()
	}
	close(release)
	for range n {
		if err := <-errs; err != nil {
			t.Errorf("Lookup() = %v", err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Errorf("fetches = %d, want 1", got)
	}
}

func TestLookupDuplicateGVKIsDeterministic(t *testing.T) {
	t.Parallel()
	const body = `{"components":{"schemas":{
		"b.Widget":{"x-kubernetes-group-version-kind":[{"group":"example.com","version":"v1","kind":"Widget"}]},
		"a.Widget":{"x-kubernetes-group-version-kind":[{"group":"example.com","version":"v1","kind":"Widget"}]},
		"c.Widget":{"x-kubernetes-group-version-kind":[{"group":"example.com","version":"v1","kind":"Widget"}]}}}}`
	for range 20 {
		client := &fakeClient{paths: map[string]openapi.GroupVersionWithContext{
			"apis/example.com/v1": fakeGV{body: []byte(body), calls: &atomic.Int32{}},
		}}
		s, err := New(client).Lookup(t.Context(), widgetGVK)
		if err != nil {
			t.Fatal(err)
		}
		if s.rootName != "a.Widget" {
			t.Fatalf("rootName = %q, want a.Widget", s.rootName)
		}
	}
}

func TestRenderSelfReferentialArray(t *testing.T) {
	t.Parallel()
	// Foo: array of Foo used to recurse in typeName until the stack overflowed.
	const body = `{"components":{"schemas":{
		"Root":{"type":"object","x-kubernetes-group-version-kind":[{"group":"example.com","version":"v1","kind":"Widget"}],
			"properties":{"foo":{"$ref":"#/components/schemas/Foo"},"m":{"$ref":"#/components/schemas/Map"}}},
		"Foo":{"type":"array","items":{"$ref":"#/components/schemas/Foo"}},
		"Map":{"type":"object","additionalProperties":{"$ref":"#/components/schemas/Map"}}}}}`
	client := &fakeClient{paths: map[string]openapi.GroupVersionWithContext{
		"apis/example.com/v1": fakeGV{body: []byte(body), calls: &atomic.Int32{}},
	}}
	s, err := New(client).Lookup(t.Context(), widgetGVK)
	if err != nil {
		t.Fatal(err)
	}
	out, err := s.Render(RenderOptions{})
	if err != nil {
		t.Fatalf("Render() = %v", err)
	}
	if !strings.Contains(out, "foo <[]") || !strings.Contains(out, "m <map[string]") {
		t.Errorf("unexpected render:\n%s", out)
	}
	if _, err := s.Render(RenderOptions{Path: "foo"}); err != nil {
		t.Errorf("Render(path foo) = %v", err)
	}
}
