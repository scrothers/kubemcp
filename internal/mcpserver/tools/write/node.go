package write

import (
	"context"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/scrothers/kubemcp/internal/impact"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

const cordonDescription = "Like `kubectl cordon NODE`: mark nodes unschedulable, so no new pods land on them; " +
	"pods already there keep running. node: one or more names; or selector for every matching node."

const uncordonDescription = "Like `kubectl uncordon NODE`: mark nodes schedulable again, undoing cordon and drain. " +
	"node: one or more names; or selector for every matching node."

// maxCordonPodLists is how many nodes' pods a cordon counts.
const maxCordonPodLists = 5

type cordonInput struct {
	Context  string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Node     string `json:"node,omitempty" jsonschema:"node names, separated by spaces or commas"`
	Selector string `json:"selector,omitempty" jsonschema:"-l: label selector for the nodes, instead of names"`
	DryRun   bool   `json:"dryRun,omitempty" jsonschema:"server-side dry run"`
	Confirm  bool   `json:"confirm,omitempty" jsonschema:"set after the user approves, for clients without confirmation prompts"`
}

func (in cordonInput) writeContext() (string, bool) { return in.Context, !in.DryRun }

func (s *Tools) cordon(ctx context.Context, req *mcp.CallToolRequest, in cordonInput) (*mcp.CallToolResult, any, error) {
	return s.setSchedulable(ctx, req, in, true)
}

func (s *Tools) uncordon(ctx context.Context, req *mcp.CallToolRequest, in cordonInput) (*mcp.CallToolResult, any, error) {
	return s.setSchedulable(ctx, req, in, false)
}

func (s *Tools) setSchedulable(ctx context.Context, req *mcp.CallToolRequest, in cordonInput, unschedulable bool) (*mcp.CallToolResult, any, error) {
	names := strings.FieldsFunc(in.Node, func(r rune) bool { return r == ' ' || r == ',' })
	if (len(names) == 0) == (in.Selector == "") {
		return nil, nil, fmt.Errorf("%w: give node names or a selector, not both", kube.ErrArgs)
	}
	b, nodeKind, err := s.Clusters.Resolve(ctx, in.Context, "nodes")
	if err != nil {
		return nil, nil, err
	}
	if in.Selector != "" {
		items, _, err := kube.ListAll(ctx, kube.Query{Backend: b, Kind: nodeKind}.Client(), metav1.ListOptions{LabelSelector: in.Selector}, kube.MaxSelected)
		if err != nil {
			return nil, nil, fmt.Errorf("nodes: %w", b.Explain(err))
		}
		if len(items) == 0 {
			return tools.Text("No nodes match " + in.Selector + ".\n"), nil, nil
		}
		for _, n := range items {
			names = append(names, n.GetName())
		}
	}
	verb, headline := "cordoned", "Cordon"
	if !unschedulable {
		verb, headline = "uncordoned", "Uncordon"
	}
	actions := make([]action, 0, len(names))
	var bad []string
	for _, name := range names {
		a, err := nodeAction(ctx, kube.Query{Backend: b, Kind: nodeKind, Name: name}, unschedulable, verb)
		if err != nil {
			bad = append(bad, err.Error())
			continue
		}
		actions = append(actions, a)
	}
	if len(bad) > 0 {
		return nil, nil, fmt.Errorf("nothing was %s:\n  %s", verb, strings.Join(bad, "\n  "))
	}
	return s.run(ctx, req, batch{
		b: b, actions: actions, dryRun: in.DryRun, confirm: in.Confirm,
		headline: headlineFor(headline, len(actions), "node(s)", b.Name),
		analyze:  analyzeCordon(actions, unschedulable),
	})
}

// nodeAction reads a node. One already in the wanted state has nothing to
// write.
func nodeAction(ctx context.Context, q kube.Query, unschedulable bool, verb string) (action, error) {
	node, err := q.Get(ctx)
	if err != nil {
		return action{}, err
	}
	ref := "node/" + q.Name
	if now, _, _ := unstructured.NestedBool(node.Object, "spec", "unschedulable"); now == unschedulable {
		return action{q: q, skip: ref + " already " + verb}, nil
	}
	return action{
		q: q, label: ref, verb: "patch", live: node,
		do: func(ctx context.Context, dryRun bool) (outcome, error) {
			after, err := patchNode(ctx, q, unschedulable, dryRun)
			if err != nil {
				return outcome{}, err
			}
			return outcome{line: ref + " " + verb + dryRunSuffix(dryRun), after: after}, nil
		},
	}, nil
}

// analyzeCordon counts the pods that keep running on the first few nodes.
func analyzeCordon(actions []action, unschedulable bool) func(context.Context, *preflight, []outcome) {
	return func(ctx context.Context, pf *preflight, _ []outcome) {
		listed := 0
		for _, a := range actions {
			if a.skip != "" {
				continue
			}
			var pods []*unstructured.Unstructured
			if unschedulable {
				if listed == maxCordonPodLists {
					pf.note("pods were counted on the first %d nodes only", maxCordonPodLists)
					break
				}
				listed++
				pods = pf.listWith(ctx, "", "Pod", "", metav1.ListOptions{FieldSelector: "spec.nodeName=" + a.q.Name})
			}
			pf.add(impact.Cordon(a.q.Name, unschedulable, pods))
		}
	}
}

func patchNode(ctx context.Context, q kube.Query, unschedulable, dryRun bool) (*unstructured.Unstructured, error) {
	body := fmt.Appendf(nil, `{"spec":{"unschedulable":%t}}`, unschedulable)
	after, err := q.Client().Patch(ctx, q.Name, types.MergePatchType, body, patchOptions(dryRun))
	if err != nil {
		return nil, q.WrapErr(err)
	}
	return after, nil
}

// setUnschedulable cordons (or uncordons) one node, reporting what it did
// as kubectl does.
func setUnschedulable(ctx context.Context, q kube.Query, unschedulable, dryRun bool) (string, error) {
	verb := map[bool]string{true: "cordoned", false: "uncordoned"}[unschedulable]
	node, err := q.Get(ctx)
	if err != nil {
		return "", err
	}
	if now, _, _ := unstructured.NestedBool(node.Object, "spec", "unschedulable"); now == unschedulable {
		return "node/" + q.Name + " already " + verb, nil
	}
	if _, err := patchNode(ctx, q, unschedulable, dryRun); err != nil {
		return "", err
	}
	return "node/" + q.Name + " " + verb + dryRunSuffix(dryRun), nil
}
