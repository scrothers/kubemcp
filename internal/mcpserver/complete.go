package mcpserver

import (
	"context"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// maxCompletions caps the values one completion returns.
const maxCompletions = 100

// complete answers completion requests: resource template variables,
// walking the API tree (context, group, version, resource, namespace,
// name, subresource, container), and prompt arguments. It filters by the
// typed prefix, sorts and caps the values. Completion is best effort:
// a failed lookup yields no values, not an error.
func (s *Server) complete(ctx context.Context, req *mcp.CompleteRequest) (*mcp.CompleteResult, error) {
	p := req.Params
	var values []string
	var args map[string]string
	if p.Context != nil {
		args = p.Context.Arguments
	}
	switch {
	case p.Ref == nil:
	case p.Ref.Type == "ref/resource":
		values = s.resources.Complete(ctx, p.Ref.URI, p.Argument.Name, args)
	case p.Ref.Type == "ref/prompt":
		values = s.prompts.Complete(ctx, p.Argument.Name, args)
	}
	values = slices.DeleteFunc(values, func(v string) bool { return !strings.HasPrefix(v, p.Argument.Value) })
	slices.Sort(values)
	values = slices.Compact(values)
	res := &mcp.CompleteResult{Completion: mcp.CompletionResultDetails{Values: values, Total: len(values)}}
	if len(values) > maxCompletions {
		res.Completion.Values = values[:maxCompletions]
		res.Completion.HasMore = true
	}
	return res, nil
}
