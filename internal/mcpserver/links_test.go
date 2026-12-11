package mcpserver

import (
	"fmt"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// links calls a tool and returns its resource links as URI → name.
func (e *env) links(t *testing.T, tool string, args map[string]any) map[string]string {
	t.Helper()
	res, err := e.cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("CallTool(%s): %v", tool, err)
	}
	out := map[string]string{}
	for _, c := range res.Content {
		if l, ok := c.(*mcp.ResourceLink); ok {
			out[l.URI] = l.Name
		}
	}
	return out
}

func TestToolResultLinks(t *testing.T) {
	t.Parallel()
	e := newResourceEnv(t)
	cases := []struct {
		name, tool string
		args       map[string]any
		want       map[string]string
	}{
		{
			name: "list", tool: "get", args: map[string]any{"resource": "pods"},
			want: map[string]string{"k8s://kind-test/api/v1/namespaces/default/pods": "pods in default"},
		},
		{
			name: "all namespaces", tool: "get", args: map[string]any{"resource": "pods", "allNamespaces": true},
			want: map[string]string{"k8s://kind-test/api/v1/pods": "pods"},
		},
		{
			name: "selector", tool: "get", args: map[string]any{"resource": "pods", "selector": "app in (web,api)"},
			want: map[string]string{"k8s://kind-test/api/v1/namespaces/default/pods?labelSelector=app%20in%20%28web%2Capi%29": "pods in default"},
		},
		{
			name: "named objects", tool: "get", args: map[string]any{"resource": "deploy/web pod/web-1", "output": "yaml"},
			want: map[string]string{
				"k8s://kind-test/apis/apps/v1/namespaces/default/deployments/web": "deployment.apps/web",
				"k8s://kind-test/api/v1/namespaces/default/pods/web-1":            "pod/web-1",
			},
		},
		{
			name: "describe", tool: "describe", args: map[string]any{"resource": "deploy/web"},
			want: map[string]string{"k8s://kind-test/apis/apps/v1/namespaces/default/deployments/web": "deployment.apps/web"},
		},
		{name: "error", tool: "get", args: map[string]any{"resource": "pod/nope", "output": "yaml"}, want: map[string]string{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := e.links(t, tc.tool, tc.args)
			if fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Errorf("links = %v, want %v", got, tc.want)
			}
			// Every link must be readable through the resource templates.
			for uri := range got {
				if _, _, err := e.read(t, uri); err != nil {
					t.Errorf("read %s: %v", uri, err)
				}
			}
		})
	}
}
