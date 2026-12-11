package cluster

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestStderrTail(t *testing.T) {
	t.Parallel()
	tail := NewStderrTail()
	clock := time.Unix(1000, 0)
	tail.now = func() time.Time { return clock }
	_, _ = tail.Write([]byte("old\n"))
	clock = clock.Add(time.Minute)
	_, _ = tail.Write([]byte("first\r\nsec"))
	_, _ = tail.Write([]byte("ond\n\nthird\n"))
	if got := tail.Since(time.Unix(1030, 0), 10); !slices.Equal(got, []string{"first", "second", "third"}) {
		t.Errorf("Since = %q", got)
	}
	if got := tail.Since(time.Time{}, 2); !slices.Equal(got, []string{"second", "third"}) {
		t.Errorf("last 2 = %q", got)
	}

	// It keeps a bounded amount, dropping the oldest, and flushes runaway
	// unfinished lines.
	big := NewStderrTail()
	for i := range 10000 {
		fmt.Fprintf(big, "line %d %s\n", i, strings.Repeat("x", 20))
	}
	_, _ = big.Write([]byte(strings.Repeat("y", stderrKeep+1)))
	got := big.Since(time.Time{}, 1<<20)
	if big.size > stderrKeep+1 || len(got) == 0 || !strings.HasPrefix(got[len(got)-1], "yyy") {
		t.Errorf("size %d, %d lines", big.size, len(got))
	}
}

// TestCapture swaps os.Stderr, so it can't run in parallel.
func TestCapture(t *testing.T) { //nolint:paralleltest // mutates os.Stderr
	tail := NewStderrTail()
	orig := os.Stderr
	restore, err := tail.Capture()
	if err != nil {
		t.Fatal(err)
	}
	if os.Stderr == orig {
		t.Fatal("os.Stderr not replaced")
	}
	fmt.Fprintln(os.Stderr, "kubemcp test: captured line (expected in test output)")
	restore()
	if os.Stderr != orig {
		t.Error("os.Stderr not restored")
	}
	if got := tail.Since(time.Time{}, 5); len(got) != 1 || !strings.Contains(got[0], "captured line") {
		t.Errorf("tail = %q", got)
	}
}

func TestStderrTailSinceEdges(t *testing.T) {
	t.Parallel()
	tail := NewStderrTail()
	_, _ = tail.Write([]byte("done\nplugin failed"))
	if got := tail.Since(time.Time{}, -1); got != nil {
		t.Errorf("Since n<0 = %q, want nil", got)
	}
	if got := tail.Since(time.Time{}, 0); got != nil {
		t.Errorf("Since n=0 = %q, want nil", got)
	}
	if got := tail.Since(time.Time{}, 5); !slices.Equal(got, []string{"done", "plugin failed"}) {
		t.Errorf("Since = %q, want the unfinished line too", got)
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, os.ErrClosed }

func TestTeeWriterIgnoresOrigErrors(t *testing.T) {
	t.Parallel()
	tail := NewStderrTail()
	w := teeWriter{failWriter{}, tail}
	if n, err := w.Write([]byte("kept\n")); n != 5 || err != nil {
		t.Errorf("Write = %d, %v", n, err)
	}
	if got := tail.Since(time.Time{}, 5); !slices.Equal(got, []string{"kept"}) {
		t.Errorf("tail = %q", got)
	}
}

func TestWarningHandler(t *testing.T) {
	t.Parallel()
	h := warningHandler{context: "x"}
	ctx, w := CollectWarnings(t.Context())
	h.HandleWarningHeaderWithContext(ctx, 299, "", "v1beta1 is deprecated")
	h.HandleWarningHeaderWithContext(ctx, 299, "", "v1beta1 is deprecated")
	h.HandleWarningHeaderWithContext(ctx, 199, "", "misc")
	h.HandleWarningHeaderWithContext(ctx, 299, "", "")
	h.HandleWarningHeaderWithContext(ctx, 299, "", "second")
	if got := w.List(); !slices.Equal(got, []string{"v1beta1 is deprecated", "second"}) {
		t.Errorf("List = %q", got)
	}
	// Without a collector it only logs.
	h.HandleWarningHeaderWithContext(context.Background(), 299, "", "background")
}
