package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"
	"k8s.io/client-go/tools/cache"
)

// Discoverer is the slice of the discovery client the registry needs.
type Discoverer interface {
	ServerGroupsAndResources() ([]*metav1.APIGroup, []*metav1.APIResourceList, error)
}

// Defaults for the refresh loop.
const (
	DefaultDebounce = 500 * time.Millisecond
	DefaultMaxWait  = 5 * time.Second
	DefaultResync   = 10 * time.Minute
	// DefaultPollResync replaces DefaultResync when the registry may not
	// watch CRDs or APIServices and polling is the only way to see changes.
	DefaultPollResync = 30 * time.Second
	DefaultRetry      = 2 * time.Second
	// DefaultSyncTimeout bounds the wait for the CRD and APIService
	// watches to start; past it the registry polls instead.
	DefaultSyncTimeout = 30 * time.Second
	maxRetries         = 5
)

// Registry keeps a live Snapshot of one cluster's API kinds.
type Registry struct {
	name string
	disc Discoverer
	dyn  dynamic.Interface
	meta metadata.Interface // optional: watches CRDs and APIServices
	log  *slog.Logger
	now  func() time.Time

	debounce, maxWait, resync, pollResync, retry, syncTimeout time.Duration

	snap  atomic.Pointer[Snapshot]
	kick  chan struct{}
	ready chan struct{}
	// readyOnce closes ready, so a second Run doesn't panic.
	readyOnce sync.Once

	refreshMu sync.Mutex // serializes refreshes
	crdHints  *hintSet[crdFacts]
	apiHints  *hintSet[schema.GroupVersion]
	retries   int    // consecutive retries scheduled for missing CRD kinds
	missing   string // the missing kinds those retries are for

	statusMu sync.Mutex
	started  bool
	lastErr  error
	lastOK   time.Time

	subMu  sync.Mutex
	subs   map[int]chan Change
	nextID int
}

// Option configures a Registry.
type Option func(*Registry)

// WithLogger sets the logger. The default is slog.Default().
func WithLogger(l *slog.Logger) Option { return func(r *Registry) { r.log = l } }

// WithDebounce sets how long the registry waits after the last CRD or
// APIService event before rediscovering, and the most it waits in total
// while events keep arriving.
func WithDebounce(quiet, maxWait time.Duration) Option {
	return func(r *Registry) { r.debounce, r.maxWait = quiet, maxWait }
}

// WithResync sets the periodic full rediscovery interval while watching
// works, and the polling interval when it doesn't.
func WithResync(watching, polling time.Duration) Option {
	return func(r *Registry) { r.resync, r.pollResync = watching, polling }
}

// WithRetry sets the base delay before retrying a failed discovery or a
// CRD that discovery doesn't serve yet. Retries back off exponentially.
func WithRetry(d time.Duration) Option { return func(r *Registry) { r.retry = d } }

// WithSyncTimeout bounds the wait for the CRD and APIService watches to
// start. A cluster that doesn't answer in time is polled instead.
func WithSyncTimeout(d time.Duration) Option { return func(r *Registry) { r.syncTimeout = d } }

// WithMetadata lets the registry watch CRDs and APIServices, by metadata
// only, to rediscover as soon as they change. Without it the registry
// polls.
func WithMetadata(m metadata.Interface) Option { return func(r *Registry) { r.meta = m } }

// New returns a Registry for the named cluster. It holds an empty snapshot
// until Run completes its first discovery.
func New(name string, disc Discoverer, dyn dynamic.Interface, opts ...Option) *Registry {
	r := &Registry{
		name:        name,
		disc:        disc,
		dyn:         dyn,
		log:         slog.Default(),
		now:         time.Now,
		debounce:    DefaultDebounce,
		maxWait:     DefaultMaxWait,
		resync:      DefaultResync,
		pollResync:  DefaultPollResync,
		retry:       DefaultRetry,
		syncTimeout: DefaultSyncTimeout,
		kick:        make(chan struct{}, 1),
		ready:       make(chan struct{}),
		subs:        map[int]chan Change{},
		crdHints:    newHintSet(crdGVR, parseCRD),
		apiHints:    newHintSet(apiServiceGVR, parseAPIService),
	}
	for _, opt := range opts {
		opt(r)
	}
	r.log = r.log.With("context", name)
	r.snap.Store(newSnapshot(nil, 0, time.Time{}))
	return r
}

// Name returns the cluster (kubeconfig context) name.
func (r *Registry) Name() string { return r.name }

// Snapshot returns the current snapshot. It is never nil.
func (r *Registry) Snapshot() *Snapshot { return r.snap.Load() }

// Ready is closed once Run has finished its first discovery attempt,
// whether or not it succeeded.
func (r *Registry) Ready() <-chan struct{} { return r.ready }

// Subscribe returns a channel of changes and a function that cancels the
// subscription. Changes may be coalesced; see Change.
func (r *Registry) Subscribe() (<-chan Change, func()) {
	r.subMu.Lock()
	defer r.subMu.Unlock()
	id := r.nextID
	r.nextID++
	ch := make(chan Change, 1)
	r.subs[id] = ch
	return ch, func() {
		r.subMu.Lock()
		defer r.subMu.Unlock()
		delete(r.subs, id)
	}
}

// Run discovers the API surface, then keeps it current until ctx is
// canceled. It returns nil on cancellation.
func (r *Registry) Run(ctx context.Context) error {
	r.statusMu.Lock()
	r.started = true
	r.statusMu.Unlock()
	// Discover first: the watches only speed up later changes, and a
	// cluster that doesn't answer should fail the first use after one
	// request timeout, not after the watches give up too.
	r.refreshAndLog(ctx)
	r.readyOnce.Do(func() { close(r.ready) })
	r.startWatches(ctx)

	resync := r.resync
	if !r.watching() {
		resync = r.pollResync
	}
	ticker := time.NewTicker(resync)
	defer ticker.Stop()

	var (
		timer     *time.Timer
		fire      <-chan time.Time
		firstKick time.Time
		stopTimer = func() {
			if timer != nil {
				timer.Stop()
			}
			timer, fire = nil, nil
		}
	)
	defer stopTimer()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-r.kick:
			switch {
			case timer == nil:
				firstKick = r.now()
				timer = time.NewTimer(r.debounce)
				fire = timer.C
			case r.now().Sub(firstKick) < r.maxWait:
				timer.Reset(r.debounce)
			}
		case <-fire:
			stopTimer()
			r.refreshAndLog(ctx)
		case <-ticker.C:
			r.refreshAndLog(ctx)
		}
	}
}

// Kick asks Run to rediscover after the debounce interval.
func (r *Registry) Kick() {
	select {
	case r.kick <- struct{}{}:
	default:
	}
}

// startWatches starts metadata-only watches on CRDs and APIServices: their
// events say when to rediscover, and their resourceVersions say which hints
// to refetch. A resource the registry can't watch (usually RBAC) is
// skipped, and so is everything without a metadata client; Run then polls.
func (r *Registry) startWatches(ctx context.Context) {
	if r.meta == nil {
		return
	}
	// The initial list isn't a change: Run just discovered. Anything that
	// changed since is caught below.
	handler := cache.ResourceEventHandlerDetailedFuncs{
		AddFunc: func(_ any, inInitialList bool) {
			if !inInitialList {
				r.Kick()
			}
		},
		UpdateFunc: func(any, any) { r.Kick() },
		DeleteFunc: func(any) { r.Kick() },
	}

	// A cluster that doesn't answer must not stall the registry: past
	// syncTimeout it polls instead.
	syncCtx, cancel := context.WithTimeout(ctx, r.syncTimeout)
	defer cancel()
	warn := func(gvr schema.GroupVersionResource, msg string, args ...any) {
		if ctx.Err() == nil { // shutting down is no slow start
			r.log.Warn(msg, append([]any{"resource", gvr.Resource}, args...)...)
		}
	}
	probe := func(gvr schema.GroupVersionResource) bool {
		if _, err := r.meta.Resource(gvr).List(syncCtx, metav1.ListOptions{Limit: 1}); err != nil {
			warn(gvr, "not watching; falling back to polling", "err", err)
			return false
		}
		return true
	}
	// Each informer runs on its own context so that one that doesn't sync
	// can be stopped, instead of kicking rediscoveries forever.
	type watch struct {
		inf  cache.SharedIndexInformer
		lis  cache.GenericLister
		stop context.CancelFunc
	}
	start := func(gvr schema.GroupVersionResource) *watch {
		infCtx, stop := context.WithCancel(ctx)
		factory := metadatainformer.NewSharedInformerFactory(r.meta, 0)
		gi := factory.ForResource(gvr)
		if _, err := gi.Informer().AddEventHandler(handler); err != nil {
			stop()
			warn(gvr, "not watching; falling back to polling", "err", err)
			return nil
		}
		factory.Start(infCtx.Done())
		return &watch{inf: gi.Informer(), lis: gi.Lister(), stop: stop}
	}
	wait := func(gvr schema.GroupVersionResource, w *watch) cache.GenericLister {
		if w == nil {
			return nil
		}
		if !cache.WaitForCacheSync(syncCtx.Done(), w.inf.HasSynced) {
			w.stop()
			warn(gvr, "watch didn't start in time; falling back to polling")
			return nil
		}
		context.AfterFunc(ctx, w.stop) // releases the context at shutdown
		return w.lis
	}
	var crdWatch, apiWatch *watch
	crdOK, apiOK := probe(crdGVR), probe(apiServiceGVR)
	if crdOK {
		crdWatch = start(crdGVR)
	}
	if apiOK {
		apiWatch = start(apiServiceGVR)
	}
	crds, apiServices := wait(crdGVR, crdWatch), wait(apiServiceGVR, apiWatch)

	r.refreshMu.Lock()
	r.crdHints.lister, r.apiHints.lister = crds, apiServices
	changed := r.dyn != nil && (r.crdHints.stale() || r.apiHints.stale())
	r.refreshMu.Unlock()
	if changed {
		r.Kick() // something changed between the discovery and the watch
	}
}

// watching reports whether both watches run.
func (r *Registry) watching() bool {
	r.refreshMu.Lock()
	defer r.refreshMu.Unlock()
	return r.crdHints.lister != nil && r.apiHints.lister != nil
}

func (r *Registry) refreshAndLog(ctx context.Context) {
	ch, err := r.Refresh(ctx)
	if err != nil {
		if ctx.Err() == nil { // shutting down isn't a failure
			r.log.Error("discovery failed", "err", err)
		}
		return
	}
	if !ch.Empty() {
		r.log.Info("api surface changed",
			"generation", ch.Snapshot.Generation, "kinds", ch.Snapshot.Len(),
			"added", len(ch.Added), "removed", len(ch.Removed), "updated", len(ch.Updated))
	}
}

// Refresh rediscovers now and publishes the result if it changed. The
// discovery client takes no context, so a refresh in flight ends when its
// requests do, bounded by the client's request timeout (see
// cluster.DefaultRequestTimeout); ctx is checked before it starts.
func (r *Registry) Refresh(ctx context.Context) (Change, error) {
	r.refreshMu.Lock()
	defer r.refreshMu.Unlock()

	prev := r.snap.Load()
	if err := ctx.Err(); err != nil {
		return Change{Snapshot: prev}, fmt.Errorf("registry: refresh: %w", err)
	}
	groups, lists, err := r.disc.ServerGroupsAndResources()
	d := discovered{groups: groups, lists: lists}
	if err != nil {
		var partial *discovery.ErrGroupDiscoveryFailed
		if !errors.As(err, &partial) {
			if ctx.Err() == nil {
				r.recordAttempt(err)
			}
			r.scheduleRetry()
			return Change{Snapshot: prev}, fmt.Errorf("registry: discover: %w", err)
		}
		if len(lists) == 0 && prev.Len() == 0 {
			// Every group failed and there is nothing to fall back on:
			// that's a failed discovery, not an empty cluster.
			if ctx.Err() == nil {
				r.recordAttempt(err)
			}
			r.scheduleRetry()
			return Change{Snapshot: prev}, fmt.Errorf("registry: discover: %w", err)
		}
		d.failed = partial.Groups
		r.log.Warn("partial discovery failure; keeping previous kinds for failed group-versions", "err", err)
	}

	r.recordAttempt(nil)
	h, crds := r.hints(ctx)
	next := build(d, prev, h, prev.Generation+1, r.now())
	ch := diff(prev, next)
	ch.FailuresChanged = !maps.Equal(prev.failed, next.failed)
	switch {
	case !ch.Empty():
		r.snap.Store(next)
		r.publish(ch)
	case ch.FailuresChanged:
		// Only the failures changed: the kinds keep their generation, but
		// subscribers learn that a group broke or recovered.
		next.Generation = prev.Generation
		r.snap.Store(next)
		ch.Snapshot = next
		r.publish(ch)
	default:
		ch.Snapshot = prev
	}

	missing := missingCRDKinds(crds, r.snap.Load())
	if key := strings.Join(missing, ","); key != r.missing {
		// A different set of missing kinds gets a fresh retry budget, so one
		// CRD that never appears doesn't starve the ones that follow.
		r.missing, r.retries = key, 0
	}
	if len(missing) > 0 {
		r.log.Debug("established CRDs not yet in discovery", "kinds", missing)
		r.scheduleRetry()
	}
	return ch, nil
}

// scheduleRetry kicks a rediscovery after an exponential backoff, at most
// maxRetries times in a row. A kick that fires after Run returns is a
// harmless non-blocking send. Callers hold refreshMu.
func (r *Registry) scheduleRetry() {
	if r.retries >= maxRetries {
		return
	}
	delay := r.retry << r.retries
	r.retries++
	time.AfterFunc(delay, r.Kick)
}

// hints brings the CRD and APIService hints up to date. A failure keeps
// the hints it had: they refine kinds, and discovery works without them.
// Callers hold refreshMu.
func (r *Registry) hints(ctx context.Context) (hints, []crdFacts) {
	h := hints{crds: map[schema.GroupResource]CRDInfo{}, aggregated: map[schema.GroupVersion]bool{}}
	facts, err := r.crdHints.refresh(ctx, r.dyn)
	if err != nil && ctx.Err() == nil {
		r.log.Debug("CRD hints incomplete", "err", err)
	}
	for _, f := range facts {
		h.crds[f.gr] = f.info
	}
	gvs, err := r.apiHints.refresh(ctx, r.dyn)
	if err != nil && ctx.Err() == nil {
		r.log.Debug("APIService hints incomplete", "err", err)
	}
	for _, gv := range gvs {
		h.aggregated[gv] = true
	}
	return h, facts
}

// missingCRDKinds lists served versions of established CRDs that the
// snapshot lacks: discovery can lag a CRD becoming Established.
func missingCRDKinds(crds []crdFacts, s *Snapshot) []string {
	var missing []string
	for _, f := range crds {
		if !f.established {
			continue
		}
		for _, v := range f.served {
			gvr := schema.GroupVersionResource{Group: f.gr.Group, Version: v, Resource: f.gr.Resource}
			if _, ok := s.Lookup(gvr); !ok {
				missing = append(missing, gvr.String())
			}
		}
	}
	slices.Sort(missing)
	return missing
}

// publish delivers ch to every subscriber. A subscriber that hasn't read its
// previous change gets the two merged rather than blocking the registry.
// Callers hold refreshMu, so there is a single sender.
func (r *Registry) publish(ch Change) {
	r.subMu.Lock()
	defer r.subMu.Unlock()
	for _, sub := range r.subs {
		select {
		case sub <- ch:
			continue
		default:
		}
		merged := ch
		select {
		case old := <-sub:
			merged = mergeChanges(old, ch)
		default: // the reader took it meanwhile
		}
		select {
		case sub <- merged:
		default:
		}
	}
}

// mergeChanges combines an undelivered change with the one after it: the
// union of their kinds, newer kinds replacing older ones for the same
// resource, and the newer snapshot.
func mergeChanges(old, next Change) Change {
	return Change{
		Added:           mergeKinds(old.Added, next.Added),
		Removed:         mergeKinds(old.Removed, next.Removed),
		Updated:         mergeKinds(old.Updated, next.Updated),
		FailuresChanged: old.FailuresChanged || next.FailuresChanged,
		Snapshot:        next.Snapshot,
	}
}

func mergeKinds(old, next []Kind) []Kind {
	if len(old) == 0 {
		return next
	}
	seen := make(map[string]bool, len(next))
	for _, k := range next {
		seen[k.Key()] = true
	}
	out := make([]Kind, 0, len(old)+len(next))
	for _, k := range old {
		if !seen[k.Key()] {
			out = append(out, k)
		}
	}
	return append(out, next...)
}
