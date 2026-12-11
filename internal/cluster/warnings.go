package cluster

import (
	"context"
	"log/slog"
	"slices"
	"sync"
)

type ctxKey int

const warningsKey ctxKey = iota

// Warnings collects the API server's Warning headers (deprecations,
// policy warnings) for one call, so they can be shown with its result.
type Warnings struct {
	mu   sync.Mutex
	list []string
}

// CollectWarnings returns a context whose requests record their warnings
// in the returned collector.
func CollectWarnings(ctx context.Context) (context.Context, *Warnings) {
	w := &Warnings{}
	return context.WithValue(ctx, warningsKey, w), w
}

// List returns the warnings, each once, in the order first seen.
func (w *Warnings) List() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.list)
}

func (w *Warnings) add(text string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !slices.Contains(w.list, text) {
		w.list = append(w.list, text)
	}
}

// warningHandler routes Warning headers to the call's collector, or, for
// background traffic like discovery and watches, to the debug log.
type warningHandler struct{ context string }

// HandleWarningHeaderWithContext implements rest.WarningHandlerWithContext.
func (h warningHandler) HandleWarningHeaderWithContext(ctx context.Context, code int, _ string, text string) {
	if code != 299 || text == "" {
		return
	}
	if w, ok := ctx.Value(warningsKey).(*Warnings); ok {
		w.add(text)
		return
	}
	slog.DebugContext(ctx, "API warning", "context", h.context, "warning", text)
}
