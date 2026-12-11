package kubetest

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ProgressToken is the token CallWithProgress sends.
const ProgressToken = "tok"

// ProgressLog records the progress notifications a client receives. Set
// its Handle as the client's ProgressNotificationHandler.
type ProgressLog struct {
	mu   sync.Mutex
	msgs []string
	last float64
	bad  string // a notification that broke the rules
}

// Handle records one notification, noting a wrong token or progress that
// goes backwards.
func (p *ProgressLog) Handle(_ context.Context, req *mcp.ProgressNotificationClientRequest) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case req.Params.ProgressToken != ProgressToken:
		p.bad = "token " + req.Params.Message
	case req.Params.Progress < p.last:
		p.bad = "progress went backwards at " + req.Params.Message
	}
	p.last = req.Params.Progress
	p.msgs = append(p.msgs, req.Params.Message)
}

// Messages returns the messages received, one per line.
func (p *ProgressLog) Messages() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return strings.Join(p.msgs, "\n")
}

// Bad describes a notification that broke the rules, or is empty.
func (p *ProgressLog) Bad() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.bad
}

// CallWithProgress calls a tool with ProgressToken and returns its text.
func CallWithProgress(t *testing.T, cs *mcp.ClientSession, tool string, args map[string]any) string {
	t.Helper()
	params := &mcp.CallToolParams{Name: tool, Arguments: args}
	params.SetProgressToken(ProgressToken)
	res, err := cs.CallTool(t.Context(), params)
	if err != nil {
		t.Fatalf("CallTool(%s): %v", tool, err)
	}
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}
