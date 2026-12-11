package read

import (
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

// Tools serves the tools that only read cluster state.
type Tools struct {
	*tools.Base
}

// New returns the read tools over base, which they share with the caller.
func New(base *tools.Base) *Tools { return &Tools{Base: base} }

// Register registers every read tool except rollout, which RegisterRollout
// registers with or without restart.
func (s *Tools) Register(srv *mcp.Server) {
	tools.Add(srv, s.Prefix, "get", getDescription, tools.ReadOnly(), s.Get)
	tools.Add(srv, s.Prefix, "describe", describeDescription, tools.ReadOnly(), s.Describe)
	tools.Add(srv, s.Prefix, "logs", logsDescription, tools.ReadOnly(), s.Logs)
	tools.Add(srv, s.Prefix, "diagnose", diagnoseDescription, tools.ReadOnly(), s.Diagnose)
	tools.Add(srv, s.Prefix, "trace", traceDescription, tools.ReadOnly(), s.Trace)
	tools.Add(srv, s.Prefix, "explain", explainDescription, tools.ReadOnly(), s.explain)
	tools.Add(srv, s.Prefix, "diff", diffDescription, tools.ReadOnly(), s.diff)
	tools.Add(srv, s.Prefix, "api_resources", apiResourcesDescription, tools.ReadOnly(), s.apiResources)
	tools.Add(srv, s.Prefix, "events", eventsDescription, tools.ReadOnly(), s.Events)
	tools.Add(srv, s.Prefix, "changes", changesDescription, tools.ReadOnly(), s.Changes)
	tools.Add(srv, s.Prefix, "wait", waitDescription, tools.ReadOnly(), s.wait)
	tools.Add(srv, s.Prefix, "top", topDescription, tools.ReadOnly(), s.top)
	tools.Add(srv, s.Prefix, "connect", connectDescription, tools.ReadOnly(), s.connect)
	tools.Add(srv, s.Prefix, "auth_can_i", canIDescription, tools.ReadOnly(), s.canI)
	tools.Add(srv, s.Prefix, "auth_whoami", whoAmIDescription, tools.ReadOnly(), s.whoAmI)
}
