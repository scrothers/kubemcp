package cluster

import (
	"context"
	"io"
	"net/http"
	"strings"
	"time"
)

// DefaultRequestTimeout bounds one API request. It is long enough for a
// large list over a slow link and short enough that a hung API server fails
// a call instead of blocking it indefinitely.
const DefaultRequestTimeout = 30 * time.Second

// timeoutTransport gives each one-shot request a deadline. Requests that
// stay open by design (watches, followed logs, and upgraded streams for
// exec, attach and port-forward) are left alone: their callers bound them.
// The deadline covers reading the body too, ending when it is closed.
type timeoutTransport struct {
	next    http.RoundTripper
	timeout time.Duration
}

func (t *timeoutTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if longLived(req) {
		return t.next.RoundTrip(req)
	}
	ctx, cancel := context.WithTimeout(req.Context(), t.timeout)
	resp, err := t.next.RoundTrip(req.WithContext(ctx))
	if err != nil {
		cancel()
		return nil, err
	}
	resp.Body = &cancelBody{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

// longLived reports whether a request stays open by design.
func longLived(req *http.Request) bool {
	q := req.URL.Query()
	if q.Get("watch") == "true" || q.Get("watch") == "1" || q.Get("follow") == "true" {
		return true
	}
	if req.Header.Get("Upgrade") != "" || strings.EqualFold(req.Header.Get("Connection"), "upgrade") {
		return true
	}
	for _, suffix := range []string{"/exec", "/attach", "/portforward"} {
		if strings.HasSuffix(req.URL.Path, suffix) {
			return true
		}
	}
	return false
}

// cancelBody ends a request's deadline when its body is closed.
type cancelBody struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}
