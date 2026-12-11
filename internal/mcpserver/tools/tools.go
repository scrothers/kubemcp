package tools

import (
	"context"
	"fmt"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
)

// DefaultPoll is how often waiting tools recheck the cluster by default.
const DefaultPoll = 2 * time.Second

// Base is what every tool needs: the clusters, how to render, and timing.
type Base struct {
	Clusters *kube.Clusters
	// RevealSecrets returns Secret data unredacted.
	RevealSecrets bool
	// Prefix is prepended to every tool name.
	Prefix string
	// Now is the clock for rendering ages.
	Now func() time.Time
	// Poll is how often waiting tools recheck the cluster.
	Poll time.Duration
}

// NewBase returns a Base over clusters with the real clock and DefaultPoll.
func NewBase(clusters *kube.Clusters) Base {
	return Base{Clusters: clusters, Now: time.Now, Poll: DefaultPoll}
}

// Titles are the tools' display names, by unprefixed tool name.
var Titles = map[string]string{
	"annotate":      "Annotate resources",
	"api_resources": "List API resources",
	"apply":         "Apply manifest",
	"auth_can_i":    "Check permissions",
	"auth_whoami":   "Show the authenticated user",
	"changes":       "Show recent changes",
	"cp":            "Copy files to or from a container",
	"create":        "Create resources",
	"delete":        "Delete resources",
	"debug":         "Debug a pod with an ephemeral container",
	"describe":      "Describe resources",
	"diagnose":      "Diagnose an unhealthy object",
	"diff":          "Diff manifest against cluster",
	"events":        "List events",
	"exec":          "Run a command in a container",
	"explain":       "Explain a resource's fields",
	"get":           "Get resources",
	"label":         "Label resources",
	"logs":          "Read container logs",
	"patch":         "Patch a resource",
	"port_forward":  "Forward local ports to a pod",
	"rollout":       "Manage rollouts",
	"scale":         "Scale a resource",
	"top":           "Show CPU and memory use",
	"trace":         "Trace why traffic does or doesn't arrive",
	"connect":       "Connect to a context",
	"cordon":        "Mark nodes unschedulable",
	"uncordon":      "Mark nodes schedulable",
	"drain":         "Drain a node",
	"wait":          "Wait for a condition",
}

// Add registers a tool on srv under prefix, with its title from Titles.
// The API server's warnings during the call (deprecated APIs, policy
// warnings) are added to its result, or to its error.
func Add[In any](srv *mcp.Server, prefix, name, description string, ann *mcp.ToolAnnotations, h mcp.ToolHandlerFor[In, any]) {
	mcp.AddTool(srv, &mcp.Tool{Name: prefix + name, Title: Titles[name], Description: description, Annotations: ann}, withWarnings(h))
}

// withWarnings wraps h to report the API warnings its requests got.
func withWarnings[In any](h mcp.ToolHandlerFor[In, any]) mcp.ToolHandlerFor[In, any] {
	return func(ctx context.Context, req *mcp.CallToolRequest, in In) (*mcp.CallToolResult, any, error) {
		ctx, warnings := kube.CollectWarnings(ctx)
		res, out, err := h(ctx, req, in)
		note := warnings()
		switch {
		case note == "":
		case err != nil:
			err = fmt.Errorf("%w\n%s", err, note)
		case res != nil:
			res.Content = append(res.Content, &mcp.TextContent{Text: note})
		default:
			res = &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: note}}}
		}
		return res, out, err
	}
}

// Text wraps s as a tool result, truncating oversized output.
func Text(s string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: kube.Truncate(s)}}}
}

// TextWithTrailer wraps body and trailer as a tool result. If it is too
// big, the body is cut and the trailer kept; hint says how to narrow the
// query.
func TextWithTrailer(body, trailer, hint string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: kube.Cut(body, trailer, hint)}}}
}

// TextTail wraps s as a tool result, keeping its end if it is too big.
func TextTail(s, hint string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: kube.CutTail(s, hint)}}}
}

// ReadOnly marks a tool as having no side effects.
func ReadOnly() *mcp.ToolAnnotations {
	return &mcp.ToolAnnotations{ReadOnlyHint: true, IdempotentHint: true}
}

// Ptr returns a pointer to v, for optional annotation fields.
func Ptr[T any](v T) *T { return &v }
