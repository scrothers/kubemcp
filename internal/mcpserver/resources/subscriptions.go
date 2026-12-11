package resources

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/registry"
)

// Subscribing to a resource URI opens one API watch for it, shared by all
// subscribers and stopped when the last one leaves. Each change sends
// notifications/resources/updated, at most once per debounce interval.

const (
	maxWatches      = 50
	defaultDebounce = time.Second
	maxWatchBackoff = 30 * time.Second
)

// ErrTooManyWatches reports that the server's watch limit is reached.
var ErrTooManyWatches = fmt.Errorf("too many subscriptions (at most %d resources)", maxWatches)

// subscribable is a Catalog that publishes its changes, as a
// registry.Registry does.
type subscribable interface {
	Subscribe() (<-chan registry.Change, func())
}

// watches tracks subscriptions: which sessions hold each URI, and the watch
// serving it.
type watches struct {
	mu       sync.Mutex
	closed   bool                                       // set by Close; no new subscriptions
	active   map[string]*uriWatch                       // by URI
	subs     map[string]map[*mcp.ServerSession]struct{} // URI → sessions subscribed
	sessions map[*mcp.ServerSession]struct{}            // sessions whose end is being awaited
	debounce time.Duration
}

// errClosed reports a subscription attempt after the server closed.
var errClosed = errors.New("server is closed")

type uriWatch struct {
	cancel  context.CancelFunc
	done    chan struct{}
	mu      sync.Mutex
	pending bool // a notification is scheduled
}

// watchSource is what a URI watches: an API watch, or catalog changes.
type watchSource struct {
	q       kube.Query
	opts    metav1.ListOptions
	catalog func(registry.Kind) bool // non-nil for discovery URIs
	// extra are further API watches that report changes to the same URI,
	// for a resource that summarizes several kinds.
	extra []watchSource
}

// maxChangesWatches is the most API watches one changes URI runs.
const maxChangesWatches = 8

// changesWatchKinds are the kinds, besides events, whose edits the changes
// timeline reports live. Secrets are left out on purpose: a watch streams
// whole objects, so it would stream their data. They still appear in the
// timeline when it is read.
var changesWatchKinds = []struct{ group, kind string }{
	{"apps", "Deployment"}, {"apps", "StatefulSet"}, {"apps", "DaemonSet"},
	{"batch", "CronJob"}, {"batch", "Job"}, {"", "Service"}, {"", "ConfigMap"},
}

// Subscribe starts watching the resource a client subscribes to, sharing
// one watch among the sessions that subscribe to the same URI.
func (s *Server) Subscribe(ctx context.Context, req *mcp.SubscribeRequest) error {
	uri := req.Params.URI
	b, src, err := s.watchSource(ctx, uri)
	if err != nil {
		return err
	}
	w := &s.watch
	w.mu.Lock()
	shared, err := w.admit(uri)
	w.mu.Unlock()
	if err != nil {
		return err
	}
	// The first list runs here, so a bad selector or a forbidden list
	// fails the subscription instead of retrying unseen in the watch.
	var begin watchStart
	if !shared {
		if src.catalog != nil {
			// Registered now, so a change right after Subscribe returns
			// isn't missed.
			begin.changes, begin.unsubscribe = b.Catalog.(subscribable).Subscribe()
		} else {
			opts := src.opts
			opts.Limit = 1
			list, err := src.q.Client().List(ctx, opts)
			if err != nil {
				return fmt.Errorf("%s: %w", uri, b.Explain(err))
			}
			begin.rv = list.GetResourceVersion()
			for _, x := range src.extra {
				xopts := x.opts
				xopts.Limit = 1
				xl, err := x.q.Client().List(ctx, xopts)
				if err != nil {
					// One kind the user can't list shouldn't end the whole
					// timeline's subscription.
					s.Log.Debug("watch: skipping sub-watch", "uri", uri, "resource", x.q.Kind.Resource, "err", err)
					continue
				}
				begin.extra = append(begin.extra, startedSource{x, xl.GetResourceVersion()})
			}
		}
	}
	used := false
	defer func() {
		if !used && begin.unsubscribe != nil {
			begin.unsubscribe()
		}
	}()
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.admit(uri); err != nil {
		return err
	}
	if w.subs[uri] == nil {
		if src.catalog != nil && begin.changes == nil {
			// Another subscriber's watch ended while this one listed.
			begin.changes, begin.unsubscribe = b.Catalog.(subscribable).Subscribe()
		}
		used = true
		wctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
		uw := &uriWatch{cancel: cancel, done: make(chan struct{})}
		w.active[uri] = uw
		w.subs[uri] = map[*mcp.ServerSession]struct{}{}
		go func() {
			defer close(uw.done)
			s.runWatch(wctx, uri, uw, src, begin)
		}()
	}
	w.subs[uri][req.Session] = struct{}{}
	if _, ok := w.sessions[req.Session]; !ok && req.Session != nil {
		// The SDK forgets a closed session's subscriptions without
		// unsubscribing, so stop its watches when it ends.
		w.sessions[req.Session] = struct{}{}
		go func(ss *mcp.ServerSession) {
			_ = ss.Wait()
			s.dropSession(ss)
		}(req.Session)
	}
	return nil
}

// Unsubscribe drops a session's subscription, stopping the watch when no
// session is left on it.
func (s *Server) Unsubscribe(_ context.Context, req *mcp.UnsubscribeRequest) error {
	w := &s.watch
	w.mu.Lock()
	var stop *uriWatch
	if subs := w.subs[req.Params.URI]; subs != nil {
		delete(subs, req.Session)
		stop = w.release(req.Params.URI)
	}
	w.mu.Unlock()
	stopWatch(stop)
	return nil
}

func (s *Server) dropSession(ss *mcp.ServerSession) {
	w := &s.watch
	w.mu.Lock()
	delete(w.sessions, ss)
	var stops []*uriWatch
	for uri, subs := range w.subs {
		if _, ok := subs[ss]; ok {
			delete(subs, ss)
			stops = append(stops, w.release(uri))
		}
	}
	w.mu.Unlock()
	for _, uw := range stops {
		stopWatch(uw)
	}
}

// admit reports whether uri already has a watch to share, or an error if
// the server is closed or a new watch would pass the limit. The caller holds
// w.mu.
func (w *watches) admit(uri string) (shared bool, err error) {
	switch {
	case w.closed:
		return false, errClosed
	case w.subs[uri] != nil:
		return true, nil
	case len(w.active) >= maxWatches:
		return false, ErrTooManyWatches
	}
	return false, nil
}

// release forgets a URI nobody holds and returns its watch to stop. The
// caller holds w.mu.
func (w *watches) release(uri string) *uriWatch {
	if len(w.subs[uri]) > 0 {
		return nil
	}
	uw := w.active[uri]
	delete(w.subs, uri)
	delete(w.active, uri)
	return uw
}

func stopWatch(uw *uriWatch) {
	if uw == nil {
		return
	}
	uw.cancel()
	<-uw.done
}

// stopWatches ends every watch; part of Server.Close.
func (s *Server) stopWatches() {
	w := &s.watch
	w.mu.Lock()
	w.closed = true
	all := make([]*uriWatch, 0, len(w.active))
	for uri, uw := range w.active {
		all = append(all, uw)
		delete(w.active, uri)
		delete(w.subs, uri)
	}
	w.mu.Unlock()
	for _, uw := range all {
		stopWatch(uw)
	}
}

// watchSource resolves what a URI's subscription watches.
func (s *Server) watchSource(ctx context.Context, uri string) (*kube.Backend, watchSource, error) {
	ref, err := parseURI(uri)
	if err != nil {
		return nil, watchSource{}, err
	}
	b, err := s.Clusters.Backend(ctx, ref.context)
	if err != nil {
		return nil, watchSource{}, err
	}
	segs := ref.segs
	if src, ok := discoverySource(segs); ok {
		if _, ok := b.Catalog.(subscribable); !ok {
			return nil, watchSource{}, fmt.Errorf("%w: context %s does not publish API changes", kube.ErrArgs, b.Name)
		}
		return b, src, nil
	}
	if len(segs) == 2 && segs[0] == "changes" && s.Changes != nil {
		src, err := changesSource(b, segs[1])
		return b, src, err
	}
	if len(segs) == 2 && segs[0] == "crds" {
		q, err := crdQuery(b, segs[1])
		if err != nil {
			return nil, watchSource{}, err
		}
		src := watchSource{q: q}
		src.opts.FieldSelector = fields.OneTermEqualSelector("metadata.name", q.Name).String()
		src.q.Name = ""
		return b, src, nil
	}
	var gv schema.GroupVersion
	switch {
	case len(segs) > 2 && segs[0] == "api":
		gv, segs = schema.GroupVersion{Version: segs[1]}, segs[2:]
	case len(segs) > 3 && segs[0] == "apis":
		gv, segs = schema.GroupVersion{Group: segs[1], Version: segs[2]}, segs[3:]
	default:
		return nil, watchSource{}, fmt.Errorf("%w: %s can't be watched", kube.ErrArgs, uri)
	}
	t, err := resolveAPIPath(b.Catalog.Snapshot(), gv, segs)
	if err != nil {
		return nil, watchSource{}, err
	}
	if t.subresource == "log" || !t.q.Kind.Supports("watch") {
		return nil, watchSource{}, fmt.Errorf("%w: %s can't be watched", kube.ErrArgs, uri)
	}
	t.q.Backend = b
	src := watchSource{q: t.q}
	if t.q.Name != "" {
		// An object, or its status or scale: watch the object.
		src.opts.FieldSelector = fields.OneTermEqualSelector("metadata.name", t.q.Name).String()
		src.q.Name = ""
	} else {
		src.opts.LabelSelector = ref.query.Get("labelSelector")
		src.opts.FieldSelector = ref.query.Get("fieldSelector")
	}
	return b, src, nil
}

// changesSource is the watch behind a changes URI: the namespace's events,
// which Subscribe lists first so a forbidden or unserved events API fails
// the subscription, plus up to maxChangesWatches-1 further kinds.
func changesSource(b *kube.Backend, namespace string) (watchSource, error) {
	snap := b.Catalog.Snapshot()
	ev, ok := snap.Preferred("", "Event")
	if !ok || !ev.Supports("watch") {
		return watchSource{}, fmt.Errorf("%w: context %s can't watch events", kube.ErrArgs, b.Name)
	}
	src := watchSource{q: kube.Query{Backend: b, Kind: ev, Namespace: namespace}}
	if err := checkTarget(apiTarget{q: src.q}); err != nil {
		return watchSource{}, err
	}
	for _, c := range changesWatchKinds {
		k, ok := snap.Preferred(c.group, c.kind)
		if ok && k.Namespaced && k.Supports("watch") && len(src.extra) < maxChangesWatches-1 {
			src.extra = append(src.extra, watchSource{q: kube.Query{Backend: b, Kind: k, Namespace: namespace}})
		}
	}
	return src, nil
}

// discoverySource matches the discovery URIs, which change with the
// catalog: /api, /apis, /apis/GROUP and the group-version paths.
func discoverySource(segs []string) (watchSource, bool) {
	var match func(registry.Kind) bool
	switch {
	case len(segs) == 1 && segs[0] == "api":
		match = func(k registry.Kind) bool { return k.GVK.Group == "" }
	case len(segs) == 1 && segs[0] == "apis":
		match = func(registry.Kind) bool { return true }
	case len(segs) == 2 && segs[0] == "api":
		match = func(k registry.Kind) bool { return k.GVK.Group == "" && k.GVK.Version == segs[1] }
	case len(segs) == 2 && segs[0] == "apis":
		match = func(k registry.Kind) bool { return k.GVK.Group == segs[1] }
	case len(segs) == 3 && segs[0] == "apis":
		match = func(k registry.Kind) bool { return k.GVK.Group == segs[1] && k.GVK.Version == segs[2] }
	default:
		return watchSource{}, false
	}
	return watchSource{catalog: match}, true
}

// watchStart is what Subscribe sets up before a watch begins: the
// resourceVersion of an API list, or a catalog subscription.
type watchStart struct {
	rv          string
	extra       []startedSource // the extra sources whose first list succeeded
	changes     <-chan registry.Change
	unsubscribe func()
}

// startedSource is an extra watch source and the resourceVersion of its
// first list.
type startedSource struct {
	src watchSource
	rv  string
}

// runWatch runs every loop of a URI's watch and returns when all have
// stopped, so a stopped watch leaves nothing running.
func (s *Server) runWatch(ctx context.Context, uri string, uw *uriWatch, src watchSource, begin watchStart) {
	if src.catalog != nil {
		s.watchCatalog(ctx, uri, uw, src.catalog, begin)
		return
	}
	var wg sync.WaitGroup
	for _, x := range begin.extra {
		wg.Go(func() { s.watchAPI(ctx, uri, uw, x.src, x.rv) })
	}
	s.watchAPI(ctx, uri, uw, src, begin.rv)
	wg.Wait()
}

func (s *Server) watchCatalog(ctx context.Context, uri string, uw *uriWatch, match func(registry.Kind) bool, begin watchStart) {
	changes := begin.changes
	defer begin.unsubscribe()
	for {
		select {
		case <-ctx.Done():
			return
		case ch := <-changes:
			for _, ks := range [][]registry.Kind{ch.Added, ch.Removed, ch.Updated} {
				if slices.ContainsFunc(ks, match) {
					s.changed(ctx, uri, uw)
					break
				}
			}
		}
	}
}

// watchAPI keeps an API watch open, re-listing to resume when it expires.
// It starts from rv, the resourceVersion of the list Subscribe made. After a
// gap it reports a change, since one may have been missed.
func (s *Server) watchAPI(ctx context.Context, uri string, uw *uriWatch, src watchSource, rv string) {
	backoff := s.Poll
	started := rv != ""
	for ctx.Err() == nil {
		if rv == "" {
			opts := src.opts
			opts.Limit = 1
			list, err := src.q.Client().List(ctx, opts)
			if err != nil {
				s.Log.Warn("watch: list failed", "uri", uri, "err", err)
				backoff = s.pause(ctx, backoff)
				continue
			}
			if started {
				s.changed(ctx, uri, uw)
			}
			started = true
			rv = list.GetResourceVersion()
		}
		opts := src.opts
		opts.ResourceVersion, opts.AllowWatchBookmarks = rv, true
		wi, err := src.q.Client().Watch(ctx, opts)
		if err != nil {
			if apierrors.IsResourceExpired(err) || apierrors.IsGone(err) {
				rv = ""
				continue
			}
			s.Log.Warn("watch failed", "uri", uri, "err", err)
			backoff = s.pause(ctx, backoff)
			continue
		}
		opened := time.Now()
		var healthy bool
		rv, healthy = s.consume(ctx, uri, uw, wi, rv)
		if healthy && time.Since(opened) >= minHealthyWatch {
			backoff = s.Poll
		} else {
			// An error event or a watch that closes at once: back off, or a
			// broken server would make this spin (and notify) in a loop.
			backoff = s.pause(ctx, backoff)
		}
	}
}

// minHealthyWatch is how long a watch must stay open to reset the backoff.
const minHealthyWatch = 5 * time.Second

// consume reads watch events until the watch ends, and returns the
// resourceVersion to resume from, or "" to re-list, and whether the watch
// ended without an error event.
func (s *Server) consume(ctx context.Context, uri string, uw *uriWatch, wi watch.Interface, rv string) (string, bool) {
	defer wi.Stop()
	for ev := range wi.ResultChan() {
		if ev.Type == watch.Error {
			s.Log.Debug("watch: error event", "uri", uri, "err", apierrors.FromObject(ev.Object))
			return "", false
		}
		if m, err := meta.Accessor(ev.Object); err == nil && m.GetResourceVersion() != "" {
			rv = m.GetResourceVersion()
		}
		if ev.Type != watch.Bookmark {
			s.changed(ctx, uri, uw)
		}
	}
	return rv, true
}

// pause waits out a backoff and returns the next one.
func (s *Server) pause(ctx context.Context, d time.Duration) time.Duration {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
	return min(2*d, maxWatchBackoff)
}

// changed schedules an update notification for uri, coalescing changes
// within the debounce interval into one.
func (s *Server) changed(ctx context.Context, uri string, uw *uriWatch) {
	uw.mu.Lock()
	defer uw.mu.Unlock()
	if uw.pending {
		return
	}
	uw.pending = true
	time.AfterFunc(s.watch.debounce, func() {
		uw.mu.Lock()
		uw.pending = false
		uw.mu.Unlock()
		if ctx.Err() != nil {
			return
		}
		if err := s.mcp.ResourceUpdated(ctx, &mcp.ResourceUpdatedNotificationParams{URI: uri}); err != nil && !errors.Is(err, context.Canceled) {
			s.Log.Warn("resource update notification failed", "uri", uri, "err", err)
		}
	})
}

// subscriptionCount reports how many URIs are watched; for tests.
func (s *Server) subscriptionCount() int {
	s.watch.mu.Lock()
	defer s.watch.mu.Unlock()
	return len(s.watch.active)
}
