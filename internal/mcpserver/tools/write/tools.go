package write

import (
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools/read"
)

// FieldManager is the server-side apply field manager kubemcp writes as.
const FieldManager = tools.FieldManager

// Tools serves the tools that change cluster state. They exist only when
// kubemcp runs with --allow-write.
type Tools struct {
	*tools.Base

	read    *read.Tools
	streams streamer
	fwd     forwards
}

// New returns the write tools over base, which they share with the
// caller. r provides rollout status for the rollout tool.
func New(base *tools.Base, r *read.Tools) *Tools {
	return &Tools{Base: base, read: r, streams: apiStreamer{}}
}

// Close stops the port forwards the tools started.
func (s *Tools) Close() { s.stopAllForwards() }

// Register registers the tools that change cluster state, and rollout with
// restart.
func (s *Tools) Register(srv *mcp.Server) {
	add(srv, s, "apply", applyDescription, &mcp.ToolAnnotations{IdempotentHint: true, DestructiveHint: tools.Ptr(false)}, s.apply)
	add(srv, s, "create", createDescription, &mcp.ToolAnnotations{DestructiveHint: tools.Ptr(false)}, s.create)
	add(srv, s, "patch", patchDescription, &mcp.ToolAnnotations{DestructiveHint: tools.Ptr(false)}, s.patch)
	add(srv, s, "label", labelDescription, &mcp.ToolAnnotations{IdempotentHint: true, DestructiveHint: tools.Ptr(false)}, s.label)
	add(srv, s, "annotate", annotateDescription, &mcp.ToolAnnotations{IdempotentHint: true, DestructiveHint: tools.Ptr(false)}, s.annotate)
	add(srv, s, "exec", execDescription, &mcp.ToolAnnotations{DestructiveHint: tools.Ptr(true), OpenWorldHint: tools.Ptr(true)}, s.exec)
	add(srv, s, "port_forward", portForwardDescription, &mcp.ToolAnnotations{DestructiveHint: tools.Ptr(false), OpenWorldHint: tools.Ptr(true)}, s.portForward)
	add(srv, s, "cp", cpDescription, &mcp.ToolAnnotations{DestructiveHint: tools.Ptr(true)}, s.cp)
	add(srv, s, "delete", deleteDescription, &mcp.ToolAnnotations{IdempotentHint: true, DestructiveHint: tools.Ptr(true)}, s.delete)
	add(srv, s, "scale", scaleDescription, &mcp.ToolAnnotations{IdempotentHint: true, DestructiveHint: tools.Ptr(false)}, s.scale)
	add(srv, s, "debug", debugDescription, &mcp.ToolAnnotations{DestructiveHint: tools.Ptr(false), OpenWorldHint: tools.Ptr(true)}, s.debug)
	add(srv, s, "cordon", cordonDescription, &mcp.ToolAnnotations{IdempotentHint: true, DestructiveHint: tools.Ptr(false)}, s.cordon)
	add(srv, s, "uncordon", uncordonDescription, &mcp.ToolAnnotations{IdempotentHint: true, DestructiveHint: tools.Ptr(false)}, s.uncordon)
	add(srv, s, "drain", drainDescription, &mcp.ToolAnnotations{DestructiveHint: tools.Ptr(true)}, s.drain)
	s.read.RegisterRollout(srv, rollouts{s})
}
