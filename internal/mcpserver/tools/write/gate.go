package write

import (
	"cmp"
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

// contexted is a write tool's input: it names the context a call changes,
// and whether the call changes anything at all.
type contexted interface {
	writeContext() (name string, writes bool)
}

// add registers a write tool whose calls are refused, before any API
// request, for contexts --allow-write doesn't cover.
func add[In contexted](srv *mcp.Server, s *Tools, name, description string, ann *mcp.ToolAnnotations, h mcp.ToolHandlerFor[In, any]) {
	tools.Add(srv, s.Prefix, name, description, ann, func(ctx context.Context, req *mcp.CallToolRequest, in In) (*mcp.CallToolResult, any, error) {
		if contextName, writes := in.writeContext(); writes {
			if err := s.Clusters.CheckWritable(contextName); err != nil {
				return nil, nil, err
			}
		}
		return h(ctx, req, in)
	})
}

// A dry run persists nothing, so it passes the gate on read-only contexts;
// RBAC and admission still apply to it.
func (in applyInput) writeContext() (string, bool)    { return in.Context, !in.DryRun }
func (in createInput) writeContext() (string, bool)   { return in.Context, !in.DryRun }
func (in patchInput) writeContext() (string, bool)    { return in.Context, !in.DryRun }
func (in metadataInput) writeContext() (string, bool) { return in.Context, !in.DryRun }
func (in deleteInput) writeContext() (string, bool)   { return in.Context, !in.DryRun }
func (in scaleInput) writeContext() (string, bool)    { return in.Context, !in.DryRun }

// exec and cp have no dry run.
func (in execInput) writeContext() (string, bool) { return in.Context, true }
func (in cpInput) writeContext() (string, bool)   { return in.Context, true }

// Listing and stopping forwards touch no cluster.
func (in portForwardInput) writeContext() (string, bool) {
	return in.Context, cmp.Or(in.Action, "start") == "start"
}
