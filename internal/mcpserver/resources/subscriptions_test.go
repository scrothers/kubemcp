package resources

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/client-go/rest"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/registry"
)

const testDebounce = 20 * time.Millisecond

// fakeWatch serves a list, and watches that stream what tests send.
type fakeWatch struct {
	events chan string
	mu     sync.Mutex
	query  []string // raw query of each watch request
	open   int
}

func (f *fakeWatch) handler(list string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("watch") != "true" {
			_, _ = io.WriteString(w, list)
			return
		}
		f.mu.Lock()
		f.query = append(f.query, r.URL.RawQuery)
		f.open++
		f.mu.Unlock()
		defer func() {
			f.mu.Lock()
			f.open--
			f.mu.Unlock()
		}()
		flusher, _ := w.(http.Flusher)
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		for {
			select {
			case <-r.Context().Done():
				return
			case ev := <-f.events:
				_, _ = io.WriteString(w, ev+"\n")
				flusher.Flush()
			}
		}
	}
}

func (f *fakeWatch) state() (open int, queries []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.open, append([]string(nil), f.query...)
}

type watchEnv struct {
	*env
	fw      *fakeWatch
	updates chan string
}

func newWatchEnv(t *testing.T) *watchEnv {
	t.Helper()
	updates := make(chan string, 16)
	e := newEnvWithClient(t, &clientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) { updates <- req.Params.URI },
	})
	e.srv.watch.debounce = testDebounce
	e.srv.Poll = 5 * time.Millisecond
	fw := &fakeWatch{events: make(chan string, 16)}
	e.api.Handle("GET json /api/v1/namespaces/default/pods", fw.handler(`{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"10"},"items":[]}`))
	return &watchEnv{env: e, fw: fw, updates: updates}
}

func (e *watchEnv) subscribe(t *testing.T, uri string) error {
	t.Helper()
	return e.cs.Subscribe(t.Context(), &mcp.SubscribeParams{URI: uri})
}

// waitFor polls cond for up to two seconds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// wantUpdates receives n updates for uri, then checks that no more come
// within a few debounce intervals.
func (e *watchEnv) wantUpdates(t *testing.T, uri string, n int) {
	t.Helper()
	for i := range n {
		select {
		case got := <-e.updates:
			if got != uri {
				t.Errorf("update %d for %q, want %q", i, got, uri)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("got %d updates, want %d", i, n)
		}
	}
	select {
	case got := <-e.updates:
		t.Errorf("unexpected extra update for %q", got)
	case <-time.After(3 * testDebounce):
	}
}

func podEvent(typ, rv string) string {
	return fmt.Sprintf(`{"type":%q,"object":{"kind":"Pod","apiVersion":"v1","metadata":{"name":"web-1","namespace":"default","resourceVersion":%q}}}`, typ, rv)
}

func TestSubscribeObject(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	uri := "k8s://kind-test/api/v1/namespaces/default/pods/web-1"
	if err := e.subscribe(t, uri); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the watch", func() bool { open, _ := e.fw.state(); return open == 1 })
	_, queries := e.fw.state()
	kubetest.WantContains(t, queries[0], "fieldSelector=metadata.name%3Dweb-1", "resourceVersion=10", "allowWatchBookmarks=true")

	// A burst of changes is one notification; a bookmark is none.
	for i := range 3 {
		e.fw.events <- podEvent("MODIFIED", fmt.Sprint(11+i))
	}
	e.wantUpdates(t, uri, 1)
	e.fw.events <- podEvent("BOOKMARK", "20")
	e.wantUpdates(t, uri, 0)
	e.fw.events <- podEvent("DELETED", "21")
	e.wantUpdates(t, uri, 1)

	// An expired watch re-lists, reports a possible missed change and
	// resumes from the new list.
	e.fw.events <- `{"type":"ERROR","object":{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Expired","code":410}}`
	e.wantUpdates(t, uri, 1)
	waitFor(t, "a second watch", func() bool { open, q := e.fw.state(); return open == 1 && len(q) == 2 })

	if err := e.cs.Unsubscribe(t.Context(), &mcp.UnsubscribeParams{URI: uri}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the watch to stop", func() bool { open, _ := e.fw.state(); return open == 0 && e.srv.subscriptionCount() == 0 })
}

func TestSubscribeList(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	uri := "k8s://kind-test/api/v1/namespaces/default/pods?labelSelector=app%3Dweb&output=wide"
	if err := e.subscribe(t, uri); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the watch", func() bool { open, _ := e.fw.state(); return open == 1 })
	_, queries := e.fw.state()
	kubetest.WantContains(t, queries[0], "labelSelector=app%3Dweb")
	kubetest.WantNotContains(t, queries[0], "metadata.name")
	e.fw.events <- podEvent("ADDED", "11")
	e.wantUpdates(t, uri, 1)
}

func TestSubscribeEndsWithSession(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	if err := e.subscribe(t, "k8s://kind-test/api/v1/namespaces/default/pods/web-1"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the watch", func() bool { return e.srv.subscriptionCount() == 1 })
	_ = e.cs.Close()
	waitFor(t, "the watch to stop", func() bool { open, _ := e.fw.state(); return open == 0 && e.srv.subscriptionCount() == 0 })
}

func TestSubscribeDiscovery(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	uri := "k8s://kind-test/apis/apps/v1"
	if err := e.subscribe(t, uri); err != nil {
		t.Fatal(err)
	}
	cat, _ := e.srv.Clusters.All()[0].Catalog.(*kubetest.FakeCatalog)
	cat.Publish(registry.Change{Added: []registry.Kind{kubetest.K("batch", "v1", "Job", "jobs", true)}})
	e.wantUpdates(t, uri, 0)
	cat.Publish(registry.Change{Updated: []registry.Kind{kubetest.K("apps", "v1", "Deployment", "deployments", true)}})
	e.wantUpdates(t, uri, 1)
}

// subscribeDirect calls the subscribe handler as the SDK does. Through the
// client, a rejected subscription on the 2026-07-28 protocol only ends the
// listen stream; Subscribe itself doesn't wait for the verdict.
func (e *watchEnv) subscribeDirect(t *testing.T, uri string) error {
	t.Helper()
	return e.srv.Subscribe(t.Context(), &mcp.SubscribeRequest{Params: &mcp.SubscribeParams{URI: uri}})
}

func TestSubscribeRejects(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	for uri, want := range map[string]string{
		"k8s://kind-test/version":                                  "can't be watched",
		"k8s://kind-test/api/v1/namespaces/default/pods/web-1/log": "can't be watched",
		"k8s://kind-test/api/v1/namespaces/default/bindings":       "can't be watched",
		"k8s://kind-test/api/v1/widgets":                           "not served",
		"k8s://nope/api":                                           "nope",
	} {
		if err := e.subscribeDirect(t, uri); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("subscribe %s: err = %v, want %q", uri, err, want)
		}
	}
	if n := e.srv.subscriptionCount(); n != 0 {
		t.Errorf("%d watches after rejected subscriptions", n)
	}
}

func TestSubscribeLimit(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	for i := range maxWatches {
		if err := e.subscribe(t, fmt.Sprintf("k8s://kind-test/api/v1/namespaces/default/pods/p%d", i)); err != nil {
			t.Fatalf("subscription %d: %v", i, err)
		}
	}
	waitFor(t, "every watch", func() bool { return e.srv.subscriptionCount() == maxWatches })
	err := e.subscribeDirect(t, "k8s://kind-test/api/v1/namespaces/default/pods/one-more")
	if !errors.Is(err, ErrTooManyWatches) {
		t.Errorf("over the limit: err = %v", err)
	}
	e.srv.Close()
	if n := e.srv.subscriptionCount(); n != 0 {
		t.Errorf("%d watches after Close", n)
	}
}

func TestWatchSourceNeedsPublishingCatalog(t *testing.T) {
	t.Parallel()
	clusters, err := kube.NewClusters([]*kube.Backend{{Name: "static", Namespace: "default", REST: &rest.RESTClient{}, Catalog: staticCatalog{}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := New(clusters).watchSource(t.Context(), "k8s://static/apis"); !errors.Is(err, kube.ErrArgs) {
		t.Errorf("err = %v, want kube.ErrArgs", err)
	}
}

type staticCatalog struct{}

func (staticCatalog) Snapshot() *registry.Snapshot {
	return registry.NewSnapshot(1, kubetest.K("", "v1", "Pod", "pods", true))
}

func TestSubscribeCRD(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	b, src, err := e.srv.watchSource(t.Context(), "k8s://kind-test/crds/widgets")
	if err != nil || b.Name != "kind-test" || src.q.Kind.Resource != "customresourcedefinitions" || src.opts.FieldSelector != "metadata.name=widgets.example.com" {
		t.Errorf("watchSource = %v, %+v, %v", b, src, err)
	}
	if _, _, err := e.srv.watchSource(t.Context(), "k8s://kind-test/crds/pods"); err == nil {
		t.Error("watching the CRD of a built-in kind")
	}
}

func TestSubscribeBacksOffFailingWatches(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	var watches atomic.Int32
	e.api.Handle("GET json /api/v1/namespaces/default/pods", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("watch") != "true" {
			_, _ = io.WriteString(w, `{"kind":"PodList","apiVersion":"v1","metadata":{"resourceVersion":"10"},"items":[]}`)
			return
		}
		// Every watch closes at once, alternating with an error event.
		if watches.Add(1)%2 == 0 {
			_, _ = io.WriteString(w, `{"type":"ERROR","object":{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"InternalError","code":500}}`+"\n")
		}
	})
	if err := e.subscribe(t, "k8s://kind-test/api/v1/namespaces/default/pods"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a few watches", func() bool { return watches.Load() >= 3 })
	time.Sleep(100 * time.Millisecond)
	// Backing off from 5ms, about six attempts fit in 100ms; spinning
	// would make hundreds.
	if n := watches.Load(); n > 12 {
		t.Errorf("%d watches in 100ms: not backing off", n)
	}
}

func TestSubscribeReportsFirstListError(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/pods", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,"message":"pods is forbidden"}`)
	})
	err := e.subscribeDirect(t, "k8s://kind-test/api/v1/namespaces/default/pods?labelSelector=app%3Dweb")
	if err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Errorf("err = %v, want the list's forbidden error", err)
	}
	if n := e.srv.subscriptionCount(); n != 0 {
		t.Errorf("%d watches after a failed first list", n)
	}
}

func TestSubscribeTwiceUnsubscribeOnce(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	uri := "k8s://kind-test/api/v1/namespaces/default/pods/web-1"
	for range 2 {
		if err := e.subscribeDirect(t, uri); err != nil {
			t.Fatal(err)
		}
	}
	// The SDK drops the session's entry on one unsubscribe, so the watch
	// must go too.
	if err := e.srv.Unsubscribe(t.Context(), &mcp.UnsubscribeRequest{Params: &mcp.UnsubscribeParams{URI: uri}}); err != nil {
		t.Fatal(err)
	}
	if n := e.srv.subscriptionCount(); n != 0 {
		t.Errorf("%d watches left after unsubscribing", n)
	}
	waitFor(t, "the watch to close", func() bool { open, _ := e.fw.state(); return open == 0 })
}

func TestSubscribeAfterClose(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	e.srv.Close()
	err := e.subscribeDirect(t, "k8s://kind-test/api/v1/namespaces/default/pods/web-1")
	if !errors.Is(err, errClosed) {
		t.Errorf("err = %v, want errClosed", err)
	}
	if n := e.srv.subscriptionCount(); n != 0 {
		t.Errorf("%d watches after Close", n)
	}
}

func TestSubscribeConcurrent(t *testing.T) {
	t.Parallel()
	e := newWatchEnv(t)
	var wg sync.WaitGroup
	for i := range 8 {
		uri := fmt.Sprintf("k8s://kind-test/api/v1/namespaces/default/pods/p%d", i%4)
		wg.Go(func() {
			for range 20 {
				_ = e.srv.Subscribe(t.Context(), &mcp.SubscribeRequest{Params: &mcp.SubscribeParams{URI: uri}})
				_ = e.srv.Unsubscribe(t.Context(), &mcp.UnsubscribeRequest{Params: &mcp.UnsubscribeParams{URI: uri}})
			}
		})
	}
	wg.Wait()
	if n := e.srv.subscriptionCount(); n != 0 {
		t.Errorf("%d watches after every subscriber left", n)
	}
	// A burst past the limit refuses the excess without leaking slots.
	for i := range maxWatches {
		if err := e.subscribeDirect(t, fmt.Sprintf("k8s://kind-test/api/v1/namespaces/default/pods/q%d", i)); err != nil {
			t.Fatalf("subscription %d after the burst: %v", i, err)
		}
	}
	e.srv.Close()
}
