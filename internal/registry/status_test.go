package registry

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

func TestStatus(t *testing.T) {
	t.Parallel()
	disc := &fakeDiscovery{}
	disc.set(discovered{}, errors.New("401 Unauthorized"))
	r := New("test", disc, nil, WithLogger(quietLogger()), WithRetry(time.Hour))
	if st := r.Status(); st.State != StateNotStarted || st.State.String() != "not started" {
		t.Errorf("before Run: %+v", st)
	}
	r.started = true
	if st := r.Status(); st.State != StateConnecting || st.State.String() != "connecting" {
		t.Errorf("started, no attempt: %+v", st)
	}

	if _, err := r.Refresh(t.Context()); err == nil {
		t.Fatal("Refresh succeeded")
	}
	st := r.Status()
	if st.State != StateFailed || st.State.String() != "failed" || st.LastError == nil || !st.LastSuccess.IsZero() {
		t.Errorf("after failure: %+v", st)
	}

	disc.set(coreOnly(), nil)
	if _, err := r.Refresh(t.Context()); err != nil {
		t.Fatal(err)
	}
	if st := r.Status(); st.State != StateReady || st.State.String() != "ready" || st.LastError != nil || st.LastSuccess.IsZero() {
		t.Errorf("after success: %+v", st)
	}

	// A later failure keeps Ready, with the error shown.
	disc.set(discovered{}, errors.New("connection refused"))
	_, _ = r.Refresh(t.Context())
	if st := r.Status(); st.State != StateReady || st.LastError == nil {
		t.Errorf("after a later failure: %+v", st)
	}

	// Shutdown isn't a failure.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	before := r.Status().LastError
	_, _ = r.Refresh(ctx)
	if !errors.Is(r.Status().LastError, before) {
		t.Error("canceled refresh recorded as an attempt")
	}
}

// TestWatchesThatDontSyncGiveUp checks that watches which never sync are
// abandoned after the sync timeout, leaving the registry polling.
func TestWatchesThatDontSyncGiveUp(t *testing.T) {
	t.Parallel()
	meta := newFakeMeta()
	var lists atomic.Int32
	meta.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
		if lists.Add(1) <= 2 {
			return false, nil, nil // the probes succeed
		}
		return true, nil, errors.New("hung") // the informers never sync
	})
	r := New("test", &fakeDiscovery{d: coreOnly()}, newFakeDynamic(), WithMetadata(meta), WithLogger(quietLogger()), WithSyncTimeout(50*time.Millisecond))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	start := time.Now()
	r.startWatches(ctx)
	if d := time.Since(start); d > waitTimeout {
		t.Errorf("startWatches took %v", d)
	}
	if r.watching() {
		t.Error("unsynced watches kept")
	}
	// Without a metadata client there is nothing to watch.
	plain := New("test", &fakeDiscovery{d: coreOnly()}, nil, WithLogger(quietLogger()))
	plain.startWatches(ctx)
	if plain.watching() {
		t.Error("watching without a metadata client")
	}
}

// TestWatchesAtShutdownDontWarn checks that a shutdown during the watch
// sync isn't reported as watches that failed to start.
func TestWatchesAtShutdownDontWarn(t *testing.T) {
	t.Parallel()
	meta := newFakeMeta()
	var lists atomic.Int32
	informing := make(chan struct{})
	var once sync.Once
	meta.PrependReactor("list", "*", func(k8stesting.Action) (bool, runtime.Object, error) {
		if lists.Add(1) <= 2 {
			return false, nil, nil // the probes succeed
		}
		once.Do(func() { close(informing) }) // an informer is syncing
		return true, nil, errors.New("hung")
	})
	var logs strings.Builder
	var mu sync.Mutex
	log := slog.New(slog.NewTextHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return logs.Write(p)
	}), nil))
	r := New("test", &fakeDiscovery{d: coreOnly()}, newFakeDynamic(), WithMetadata(meta), WithLogger(log), WithSyncTimeout(time.Minute))
	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		<-informing
		cancel()
	}()
	r.startWatches(ctx)
	if lists.Load() < 3 {
		t.Fatal("startWatches returned before an informer listed")
	}
	if r.watching() {
		t.Error("unsynced watches kept at shutdown")
	}
	mu.Lock()
	defer mu.Unlock()
	if strings.Contains(logs.String(), "WARN") {
		t.Errorf("warned at shutdown:\n%s", logs.String())
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
