package read

import (
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestConnect(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	runToolCases(t, e, "connect", []toolCase{
		{Name: "default", Want: []string{"context: kind-test", "state: ready", "kinds: "}},
		{Name: "named", Args: map[string]any{"context": "bare"}, Want: []string{"context: bare", "kinds: 1"}},
		{Name: "not connected", Args: map[string]any{"context": "empty"}, WantErr: true, Want: []string{`context "empty": API discovery has not succeeded yet`, "context: empty", "kinds: 0"}},
		{Name: "unknown", Args: map[string]any{"context": "nope"}, WantErr: true, Want: []string{`unknown context "nope"`}},
	})

	res, err := e.cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "connect"})
	if err != nil {
		t.Fatal(err)
	}
	link, ok := res.Content[len(res.Content)-1].(*mcp.ResourceLink)
	if !ok || link.URI != "k8s://kind-test" {
		t.Errorf("last content = %+v, want a link to k8s://kind-test", res.Content[len(res.Content)-1])
	}
	if tool := e.tools(t)["connect"]; tool == nil || !tool.Annotations.ReadOnlyHint || tool.Title != "Connect to a context" {
		t.Errorf("connect tool = %+v", tool)
	}
}
