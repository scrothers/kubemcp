package resources

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

// changesRecorder stands in for the changes tool: it renders a fixed text
// and records how it was called.
type changesRecorder struct {
	mu    sync.Mutex
	calls [][3]string // context, namespace, since
	err   error
}

func (c *changesRecorder) render(_ context.Context, contextName, namespace, since string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, [3]string{contextName, namespace, since})
	if c.err != nil {
		return "", c.err
	}
	return "timeline of " + namespace + " over " + cmpOr(since, "default"), nil
}

func (c *changesRecorder) last() [3]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.calls) == 0 {
		return [3]string{}
	}
	return c.calls[len(c.calls)-1]
}

func cmpOr(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

func TestReadChanges(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	body, mime, err := e.read(t, "k8s://kind-test/changes/prod?since=6h")
	if err != nil {
		t.Fatal(err)
	}
	if body != "timeline of prod over 6h" || mime != "text/plain" {
		t.Errorf("read = %q (%s)", body, mime)
	}
	if got := e.changes.last(); got != [3]string{"kind-test", "prod", "6h"} {
		t.Errorf("Changes called with %v", got)
	}
	if body, _, err = e.read(t, "k8s://kind-test/changes/prod"); err != nil || body != "timeline of prod over default" {
		t.Errorf("without since: %q, %v", body, err)
	}
	if got := e.changes.last(); got[2] != "" {
		t.Errorf("since = %q, want the default left to the tool", got[2])
	}

	e.changes.mu.Lock()
	e.changes.err = fmt.Errorf("%w: since is bad", kube.ErrArgs)
	e.changes.mu.Unlock()
	if _, _, err = e.read(t, "k8s://kind-test/changes/prod?since=x"); err == nil || !strings.Contains(err.Error(), "since is bad") {
		t.Errorf("err = %v, want the tool's error", err)
	}
	if _, _, err = e.read(t, "k8s://nope/changes/prod"); err == nil {
		t.Error("read of an unknown context succeeded")
	}
	if _, _, err = e.read(t, "k8s://kind-test/changes"); err == nil {
		t.Error("read of changes without a namespace succeeded")
	}
}

func TestChangesTemplateOffered(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	tr, err := e.cs.ListResourceTemplates(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var found *mcp.ResourceTemplate
	for _, rt := range tr.ResourceTemplates {
		if rt.Name == "changes" {
			found = rt
		}
	}
	if found == nil || found.URITemplate != "k8s://{context}/changes/{namespace}{?since}" || found.MIMEType != "text/plain" {
		t.Errorf("changes template = %+v", found)
	}

	// Without a renderer there is nothing to serve, so nothing is offered.
	api := kubetest.NewFakeAPI(t)
	s := New(kubetest.Clusters(t, api))
	srv := mcp.NewServer(&mcp.Implementation{Name: "kubemcp-test", Version: "test"}, nil)
	s.Register(srv)
	cs := kubetest.Connect(t, srv, nil)
	tr, err = cs.ListResourceTemplates(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if slices.ContainsFunc(tr.ResourceTemplates, func(rt *mcp.ResourceTemplate) bool { return rt.Name == "changes" }) {
		t.Error("changes offered without a renderer")
	}
	if _, _, err := kubetest.ReadResource(t, cs, "k8s://kind-test/changes/default"); err == nil {
		t.Error("changes read without a renderer")
	}
}

func TestCompleteChangesSince(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	got := e.srv.Complete(t.Context(), "k8s://{context}/changes/{namespace}{?since}", "since", map[string]string{"context": "nope"})
	if !slices.Contains(got, "1h") || !slices.Contains(got, "7d") {
		t.Errorf("since completions = %v", got)
	}
	if got := e.srv.Complete(t.Context(), "k8s://{context}/changes/{namespace}{?since}", "context", nil); !slices.Contains(got, "kind-test") {
		t.Errorf("context completions = %v", got)
	}
}

// changesPaths are the API paths a changes URI for namespace default
// watches, and whether a changes subscription may touch them.
var changesPaths = []string{
	"/api/v1/namespaces/default/events",
	"/apis/apps/v1/namespaces/default/deployments",
	"/apis/apps/v1/namespaces/default/statefulsets",
	"/apis/apps/v1/namespaces/default/daemonsets",
	"/apis/batch/v1/namespaces/default/cronjobs",
	"/apis/batch/v1/namespaces/default/jobs",
	"/api/v1/namespaces/default/services",
	"/api/v1/namespaces/default/configmaps",
}

const changesURI = "k8s://kind-test/changes/default?since=1h"

// changesWatchEnv serves a fake watch on each of changesPaths.
type changesWatchEnv struct {
	*watchEnv
	watches map[string]*fakeWatch
}

func newChangesWatchEnv(t *testing.T) *changesWatchEnv {
	t.Helper()
	e := &changesWatchEnv{watchEnv: newWatchEnv(t), watches: map[string]*fakeWatch{}}
	for _, p := range changesPaths {
		fw := &fakeWatch{events: make(chan string, 16)}
		e.watches[p] = fw
		e.api.Handle("GET json "+p, fw.handler(`{"kind":"List","apiVersion":"v1","metadata":{"resourceVersion":"10"},"items":[]}`))
	}
	return e
}

// open is how many watch requests are open across every path.
func (e *changesWatchEnv) open() int {
	n := 0
	for _, fw := range e.watches {
		o, _ := fw.state()
		n += o
	}
	return n
}

func objEvent(kind, typ, rv string) string {
	return fmt.Sprintf(`{"type":%q,"object":{"kind":%q,"apiVersion":"v1","metadata":{"name":"x","namespace":"default","resourceVersion":%q}}}`, typ, kind, rv)
}

func TestSubscribeChanges(t *testing.T) {
	t.Parallel()
	e := newChangesWatchEnv(t)
	var secretsTouched atomic.Bool
	touched := func(w http.ResponseWriter, _ *http.Request) {
		secretsTouched.Store(true)
		_, _ = io.WriteString(w, `{"kind":"SecretList","apiVersion":"v1","metadata":{},"items":[]}`)
	}
	e.api.Handle("GET json /api/v1/namespaces/default/secrets", touched)
	e.api.Handle("GET table /api/v1/namespaces/default/secrets", touched)

	if err := e.subscribe(t, changesURI); err != nil {
		t.Fatal(err)
	}
	// One admitted subscription runs a watch per kind, and no more.
	waitFor(t, "every sub-watch", func() bool { return e.open() == len(changesPaths) })
	if len(changesPaths) > maxChangesWatches || e.srv.subscriptionCount() != 1 {
		t.Errorf("%d paths, %d subscriptions", len(changesPaths), e.srv.subscriptionCount())
	}
	for p, fw := range e.watches {
		if _, q := fw.state(); len(q) != 1 || !strings.Contains(q[0], "resourceVersion=10") {
			t.Errorf("%s watched with %v", p, q)
		}
	}

	// An event on any one of the watches notifies the URI, once for a burst.
	for _, p := range changesPaths {
		kind := map[bool]string{true: "Event", false: "Deployment"}[strings.HasSuffix(p, "/events")]
		e.watches[p].events <- objEvent(kind, "MODIFIED", "11")
		e.wantUpdates(t, changesURI, 1)
	}
	e.watches[changesPaths[1]].events <- objEvent("Deployment", "BOOKMARK", "12")
	e.wantUpdates(t, changesURI, 0)

	// A second subscriber shares the watches; one leaving keeps them.
	if err := e.subscribeDirect(t, changesURI); err != nil {
		t.Fatal(err)
	}
	if n := e.open(); n != len(changesPaths) {
		t.Errorf("%d watches open after a second subscriber", n)
	}

	if err := e.cs.Unsubscribe(t.Context(), &mcp.UnsubscribeParams{URI: changesURI}); err != nil {
		t.Fatal(err)
	}
	if n, subs := e.open(), e.srv.subscriptionCount(); n != len(changesPaths) || subs != 1 {
		t.Errorf("after one of two subscribers left: %d watches open, %d subscriptions", n, subs)
	}
	if err := e.srv.Unsubscribe(t.Context(), &mcp.UnsubscribeRequest{Params: &mcp.UnsubscribeParams{URI: changesURI}}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "every sub-watch to stop", func() bool { return e.open() == 0 && e.srv.subscriptionCount() == 0 })
	if secretsTouched.Load() {
		t.Error("the changes subscription listed or watched Secrets")
	}
}

func TestSubscribeChangesStopsEverySubWatch(t *testing.T) {
	t.Parallel()
	e := newChangesWatchEnv(t)
	for range 3 {
		if err := e.subscribeDirect(t, changesURI); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "every sub-watch", func() bool { return e.open() == len(changesPaths) })
		e.srv.watch.mu.Lock()
		uw := e.srv.watch.active[changesURI]
		e.srv.watch.mu.Unlock()
		// Unsubscribing waits for every loop to end: when it returns, the
		// watch's done channel is closed, so no loop is left running.
		if err := e.srv.Unsubscribe(t.Context(), &mcp.UnsubscribeRequest{Params: &mcp.UnsubscribeParams{URI: changesURI}}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-uw.done:
		default:
			t.Fatal("a watch loop outlived Unsubscribe")
		}
		waitFor(t, "the servers to see the watches close", func() bool { return e.open() == 0 })
		if n := e.srv.subscriptionCount(); n != 0 {
			t.Fatalf("%d subscriptions left", n)
		}
	}

	// Closing the server, and a session that ends, stop them as well.
	if err := e.subscribe(t, changesURI); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "every sub-watch", func() bool { return e.open() == len(changesPaths) })
	_ = e.cs.Close()
	waitFor(t, "the session's watches to stop", func() bool { return e.open() == 0 && e.srv.subscriptionCount() == 0 })
	if err := e.subscribeDirect(t, changesURI); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "every sub-watch", func() bool { return e.open() == len(changesPaths) })
	e.srv.Close()
	waitFor(t, "Close to end every sub-watch", func() bool { return e.open() == 0 && e.srv.subscriptionCount() == 0 })
}

func TestSubscribeChangesSkipsKindsItCannotList(t *testing.T) {
	t.Parallel()
	e := newChangesWatchEnv(t)
	e.api.Handle("GET json /apis/batch/v1/namespaces/default/jobs", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "jobs is forbidden")
	})
	if err := e.subscribe(t, changesURI); err != nil {
		t.Fatalf("one forbidden kind failed the subscription: %v", err)
	}
	waitFor(t, "the other sub-watches", func() bool { return e.open() == len(changesPaths)-1 })
	e.watches["/apis/apps/v1/namespaces/default/statefulsets"].events <- objEvent("StatefulSet", "ADDED", "11")
	e.wantUpdates(t, changesURI, 1)
}

func TestSubscribeChangesNeedsEvents(t *testing.T) {
	t.Parallel()
	e := newChangesWatchEnv(t)
	e.api.Handle("GET json /api/v1/namespaces/default/events", func(w http.ResponseWriter, _ *http.Request) {
		kubetest.WriteStatus(w, http.StatusForbidden, "Forbidden", "events is forbidden")
	})
	err := e.subscribeDirect(t, changesURI)
	if err == nil || !strings.Contains(err.Error(), "forbidden") {
		t.Errorf("err = %v, want the events list's forbidden error", err)
	}
	if n := e.srv.subscriptionCount(); n != 0 || e.open() != 0 {
		t.Errorf("%d subscriptions, %d watches after a failed subscribe", n, e.open())
	}
	if _, _, err := e.srv.watchSource(t.Context(), "k8s://kind-test/changes/bad%25ns"); err == nil {
		t.Error("an invalid namespace was accepted")
	}
	if _, _, err := e.srv.watchSource(t.Context(), "k8s://bare/changes/default"); !errors.Is(err, kube.ErrArgs) {
		t.Errorf("a context that can't watch events: err = %v", err)
	}
}

func TestChangesSourceCapsWatches(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	b := e.srv.Clusters.All()[0]
	src, err := changesSource(b, "default")
	if err != nil {
		t.Fatal(err)
	}
	// TestKinds serves every kind but CronJob's siblings are all present:
	// events plus the seven watched kinds make the limit exactly.
	if got := 1 + len(src.extra); got > maxChangesWatches {
		t.Errorf("%d watches, limit %d", got, maxChangesWatches)
	}
	for _, x := range src.extra {
		if x.q.Kind.Resource == "secrets" {
			t.Error("Secrets are watched")
		}
	}
}
