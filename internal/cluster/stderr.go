package cluster

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"
)

// stderrKeep is how many bytes of recent stderr output StderrTail keeps.
const stderrKeep = 64 << 10

// StderrTail keeps the recent output written to the process's stderr, so
// errors from credential plugins (aws, gke-gcloud-auth-plugin, kubelogin),
// which client-go runs with the process's stderr, can quote what the
// plugin said.
type StderrTail struct {
	mu    sync.Mutex
	lines []stampedLine
	size  int
	part  []byte    // an unfinished line
	partT time.Time // when part began
	now   func() time.Time
}

type stampedLine struct {
	at   time.Time
	text string
}

// NewStderrTail returns an empty tail.
func NewStderrTail() *StderrTail { return &StderrTail{now: time.Now} }

// Write records p, line by line, and never fails.
func (t *StderrTail) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.part) == 0 {
		t.partT = t.now()
	}
	t.part = append(t.part, p...)
	for {
		i := bytes.IndexByte(t.part, '\n')
		if i < 0 {
			break
		}
		t.add(string(t.part[:i]))
		t.part = t.part[i+1:]
		t.partT = t.now()
	}
	if len(t.part) > stderrKeep {
		t.add(string(t.part))
		t.part = nil
	}
	return len(p), nil
}

func (t *StderrTail) add(line string) {
	line = strings.TrimRight(line, "\r")
	if line == "" {
		return
	}
	t.lines = append(t.lines, stampedLine{t.now(), line})
	t.size += len(line)
	for t.size > stderrKeep && len(t.lines) > 1 {
		t.size -= len(t.lines[0].text)
		t.lines = t.lines[1:]
	}
}

// Since returns at most n of the last lines written at or after since,
// including an unfinished last line: a plugin may fail without a newline.
func (t *StderrTail) Since(since time.Time, n int) []string {
	if n <= 0 {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []string
	for _, l := range t.lines {
		if !l.at.Before(since) {
			out = append(out, l.text)
		}
	}
	if p := strings.TrimRight(string(t.part), "\r"); p != "" && !t.partT.Before(since) {
		out = append(out, p)
	}
	return out[max(0, len(out)-n):]
}

// teeWriter feeds every write to t and to orig, ignoring orig's errors: a
// closed real stderr (EPIPE) must not stop the pipe being drained, or every
// later stderr write would block.
type teeWriter struct {
	orig io.Writer
	t    *StderrTail
}

func (w teeWriter) Write(p []byte) (int, error) {
	_, _ = w.t.Write(p)
	_, _ = w.orig.Write(p)
	return len(p), nil
}

// Capture points os.Stderr at a pipe whose output goes both to the real
// stderr and to t. Call it before building any client: client-go's exec
// authenticator keeps the os.Stderr it sees when it is created. The
// returned func restores os.Stderr and waits for the copy to finish.
func (t *StderrTail) Capture() (func(), error) {
	r, w, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("cluster: capture stderr: %w", err)
	}
	orig := os.Stderr
	os.Stderr = w
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, err := io.Copy(teeWriter{orig, t}, r)
		if err != nil && !errors.Is(err, os.ErrClosed) {
			slog.Error("stderr copy stopped", "err", err)
		}
	}()
	return func() {
		os.Stderr = orig
		_ = w.Close() // ends the copy
		<-done
		_ = r.Close()
	}, nil
}
