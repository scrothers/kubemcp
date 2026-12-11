package prompts

import "github.com/scrothers/kubemcp/internal/mcpserver/tools/read"

// Server serves kubemcp's prompts. They gather evidence with the read
// tools and name the tools to use next.
type Server struct {
	read *read.Tools
}

// New returns the prompts over r, whose clusters and tool prefix they use.
func New(r *read.Tools) *Server { return &Server{read: r} }
