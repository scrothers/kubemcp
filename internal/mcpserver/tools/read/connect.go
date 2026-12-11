package read

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

const connectDescription = "Connect to a kubeconfig context and report its status: whether kubemcp reached " +
	"the cluster, how many kinds discovery found, the last error and any API groups failing discovery. " +
	"kubectl has no equivalent, and it is optional: every tool connects its context on first use, and only " +
	"the default context connects at startup. Use it to check a context's credentials or network before " +
	"working in it, or to see why it fails. Waits up to 30s for the first discovery. The same status is the " +
	"resource k8s://CONTEXT."

type connectInput struct {
	Context string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
}

// connect is the connect tool.
func (s *Tools) connect(ctx context.Context, _ *mcp.CallToolRequest, in connectInput) (*mcp.CallToolResult, any, error) {
	b, err := s.Clusters.Lookup(in.Context)
	if err != nil {
		return nil, nil, err
	}
	connErr := b.Connect(ctx)
	text := b.StatusReport()
	if connErr != nil {
		text = connErr.Error() + "\n\n" + text
	}
	res := tools.Text(text)
	res.IsError = connErr != nil
	res.Content = append(res.Content, &mcp.ResourceLink{
		URI: kube.ContextURI(b.Name), Name: b.Name, Title: b.Name + ": connection status", MIMEType: kube.YAMLMIME,
	})
	return res, nil, nil
}
