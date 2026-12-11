package tools

import (
	"context"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Progress reports a long tool call's Progress to a client that asked for
// it with a Progress token: elapsed seconds, against the call's time limit,
// with a status message. Without a token it does nothing.
type Progress struct {
	ss    *mcp.ServerSession
	token any
	start time.Time
	total float64 // seconds; 0 if unknown
}

// NewProgress starts tracking a call against its time limit; reports go
// nowhere unless the request carries a progress token.
func NewProgress(req *mcp.CallToolRequest, limit time.Duration) *Progress {
	p := &Progress{start: time.Now(), total: limit.Seconds()}
	if req != nil && req.Params != nil && req.Session != nil {
		p.ss, p.token = req.Session, req.Params.GetProgressToken()
	}
	return p
}

// Report sends one progress notification.
func (p *Progress) Report(ctx context.Context, msg string) {
	if p == nil || p.token == nil {
		return
	}
	// Progress is advisory: a failed notification doesn't fail the call.
	_ = p.ss.NotifyProgress(ctx, &mcp.ProgressNotificationParams{
		ProgressToken: p.token,
		Progress:      time.Since(p.start).Seconds(),
		Total:         p.total,
		Message:       msg,
	})
}

// Heartbeat reports every interval, with msg's message, until the
// returned function is called.
func (p *Progress) Heartbeat(ctx context.Context, every time.Duration, msg func() string) (stop func()) {
	if p == nil || p.token == nil {
		return func() {}
	}
	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		t := time.NewTicker(every)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				p.Report(ctx, msg())
			}
		}
	}()
	return func() {
		close(done)
		<-finished
	}
}

// Elapsed is the time since the call started.
func (p *Progress) Elapsed() time.Duration { return time.Since(p.start) }
