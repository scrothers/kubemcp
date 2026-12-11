package write

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

const applyDescription = "Like `kubectl apply --server-side -f`: create or update objects from a YAML or JSON " +
	"manifest (several documents and Lists allowed) using server-side apply as field manager \"kubemcp\". " +
	"Reports created / configured / unchanged per object. Use diff first to preview, or dryRun."

type applyInput struct {
	tools.ManifestInput
	DryRun  bool `json:"dryRun,omitempty" jsonschema:"server-side dry run (--dry-run=server): validate and report without persisting"`
	Confirm bool `json:"confirm,omitempty" jsonschema:"set after the user approves the changes, for clients without confirmation prompts"`
}

func (s *Tools) apply(ctx context.Context, req *mcp.CallToolRequest, in applyInput) (*mcp.CallToolResult, any, error) {
	b, items, err := s.ManifestItems(ctx, in.ManifestInput, "patch")
	if err != nil {
		return nil, nil, err
	}
	actions := make([]action, 0, len(items))
	var bad []string
	for _, it := range items {
		a, err := s.applyAction(ctx, b, it, in.Force)
		if err != nil {
			bad = append(bad, fmt.Sprintf("%s: %v", it.Ref(), err))
			continue
		}
		actions = append(actions, a)
	}
	if len(bad) > 0 {
		return nil, nil, fmt.Errorf("nothing was applied:\n  %s", strings.Join(bad, "\n  "))
	}
	return s.run(ctx, req, batch{
		b: b, actions: actions, dryRun: in.DryRun, confirm: in.Confirm, payload: []byte(in.Manifest),
		headline: headlineFor("Apply", len(actions), "object(s)", b.Name),
	})
}

// applyAction reads the object's live state and prepares its server-side
// apply.
func (s *Tools) applyAction(ctx context.Context, b *kube.Backend, it tools.ManifestItem, force bool) (action, error) {
	if it.Err != nil {
		return action{}, it.Err
	}
	live, found, err := tools.LiveObject(ctx, b, it)
	if err != nil {
		return action{}, err
	}
	verb := "patch"
	if !found {
		verb = "create"
	}
	q := it.Query(b)
	return action{
		q: q, label: it.Ref() + kube.InNamespace(q.Namespace), verb: verb, live: live,
		do: func(ctx context.Context, dryRun bool) (outcome, error) {
			got, err := tools.ServerApply(ctx, b, it, force, dryRun)
			if err != nil {
				return outcome{}, fmt.Errorf("%s: %w", it.Ref(), err)
			}
			result := appliedVerb(live, found, got)
			o := outcome{line: it.Ref() + " " + result + dryRunSuffix(dryRun), after: got}
			if result == "unchanged" {
				o.noopLine = it.Ref() + " unchanged"
			}
			return o, nil
		},
	}, nil
}

// appliedVerb says what an apply did to an object: created, configured or
// unchanged.
func appliedVerb(live *unstructured.Unstructured, found bool, got *unstructured.Unstructured) string {
	switch {
	case !found:
		return "created"
	case reflect.DeepEqual(tools.Normalized(live), tools.Normalized(got)):
		return "unchanged"
	default:
		return "configured"
	}
}
