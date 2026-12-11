package mcpserver

import (
	"encoding/base64"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// How clients display kubemcp and its tools.

// iconSVG is a generic mark: a hexagon with a "k". It deliberately doesn't
// resemble the Kubernetes logo, a CNCF trademark.
const iconSVG = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">` +
	`<path d="M32 4 56 18v28L32 60 8 46V18z" fill="#3b5bdb"/>` +
	`<path d="M25 19v26M25 35l13-15M29 31l10 14" stroke="#fff" stroke-width="5" stroke-linecap="round" stroke-linejoin="round" fill="none"/>` +
	`</svg>`

func implementation(version string) *mcp.Implementation {
	return &mcp.Implementation{
		Name:        "kubemcp",
		Title:       "kubemcp",
		Description: "Kubernetes clusters through kubectl-style tools, k8s:// resources and debugging prompts",
		Version:     version,
		Icons: []mcp.Icon{{
			Source:   "data:image/svg+xml;base64," + base64.StdEncoding.EncodeToString([]byte(iconSVG)),
			MIMEType: "image/svg+xml",
			Sizes:    []string{"any"},
		}},
	}
}
