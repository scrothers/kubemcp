package mcpserver

import (
	"slices"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

func newResourceEnv(t *testing.T) *env {
	t.Helper()
	e := newEnv(t)
	kubetest.ResourceRoutes(e.api)
	return e
}

func (e *env) read(t *testing.T, uri string) (string, string, error) {
	t.Helper()
	return kubetest.ReadResource(t, e.cs, uri)
}

// TestComplete checks the dispatch, prefix filter, order and cap; the
// resources and prompts packages test their own values.
func TestComplete(t *testing.T) {
	t.Parallel()
	e := newResourceEnv(t)
	const obj = "k8s://{context}/api/v1/namespaces/{namespace}/{resource}/{name}"
	cases := []struct {
		name    string
		ref     *mcp.CompleteReference
		arg     string
		value   string
		args    map[string]string
		want    []string
		hasMore bool
	}{
		{name: "resource", ref: &mcp.CompleteReference{Type: "ref/resource", URI: obj}, arg: "context", want: []string{"bare", "empty", "kind-test"}},
		{name: "resource prefix", ref: &mcp.CompleteReference{Type: "ref/resource", URI: obj}, arg: "context", value: "ki", want: []string{"kind-test"}},
		{name: "capped", ref: &mcp.CompleteReference{Type: "ref/resource", URI: obj}, arg: "name", value: "cm-", args: map[string]string{"namespace": "default", "resource": "configmaps"}, hasMore: true},
		{name: "prompt", ref: &mcp.CompleteReference{Type: "ref/prompt", Name: "debug-pod"}, arg: "context", want: []string{"bare", "empty", "kind-test"}},
		{name: "unknown prompt argument", ref: &mcp.CompleteReference{Type: "ref/prompt", Name: "x"}, arg: "a"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			res, err := e.cs.Complete(t.Context(), &mcp.CompleteParams{
				Ref:      tc.ref,
				Argument: mcp.CompleteParamsArgument{Name: tc.arg, Value: tc.value},
				Context:  &mcp.CompleteContext{Arguments: tc.args},
			})
			if err != nil {
				t.Fatal(err)
			}
			got := res.Completion.Values
			if tc.hasMore {
				if !res.Completion.HasMore || len(got) != maxCompletions || res.Completion.Total != 150 {
					t.Errorf("hasMore=%v len=%d total=%d", res.Completion.HasMore, len(got), res.Completion.Total)
				}
				return
			}
			if !slices.Equal(got, tc.want) && (len(got) != 0 || len(tc.want) != 0) {
				t.Errorf("values = %v, want %v", got, tc.want)
			}
		})
	}
}
