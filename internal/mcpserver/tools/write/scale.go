package write

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
)

const scaleDescription = "Like `kubectl scale`: set the replica count of anything with a scale subresource " +
	"(deployments, statefulsets, replicasets, and CRDs that declare one). resource: `deploy/web` or " +
	"`deployment web`. currentReplicas makes the change conditional, as kubectl's --current-replicas does."

type scaleInput struct {
	Context         string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource        string `json:"resource" jsonschema:"kubectl scale arguments: TYPE NAME... or TYPE/NAME..."`
	Namespace       string `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	Replicas        int32  `json:"replicas" jsonschema:"--replicas: the new replica count"`
	CurrentReplicas *int32 `json:"currentReplicas,omitempty" jsonschema:"--current-replicas: only scale if the count is currently this"`
	DryRun          bool   `json:"dryRun,omitempty" jsonschema:"server-side dry run: validate without changing anything"`
	Confirm         bool   `json:"confirm,omitempty" jsonschema:"set after the user approves the new count, for clients without confirmation prompts"`
}

func (s *Tools) scale(ctx context.Context, req *mcp.CallToolRequest, in scaleInput) (*mcp.CallToolResult, any, error) {
	if in.Replicas < 0 {
		return nil, nil, fmt.Errorf("%w: replicas must be zero or more", kube.ErrArgs)
	}
	b, targets, err := s.Clusters.NamedTargets(ctx, in.Context, in.Resource, "scale")
	if err != nil {
		return nil, nil, err
	}
	for _, t := range targets {
		if !slices.Contains(t.Kind.Subresources, "scale") {
			return nil, nil, fmt.Errorf("%s has no scale subresource", t.Kind.Resource)
		}
	}
	patch := []byte(`{"spec":{"replicas":` + strconv.Itoa(int(in.Replicas)) + `}}`)

	var actions []action
	var bad []string
	for _, t := range targets {
		base := kube.Query{Backend: b, Kind: t.Kind, Namespace: kube.NamespaceFor(b, t.Kind, in.Namespace, false)}
		for _, q := range t.Queries(base) {
			a, err := scaleAction(ctx, q, in.CurrentReplicas, patch)
			if err != nil {
				bad = append(bad, fmt.Sprintf("%s/%s: %v", kube.KindRef(t.Kind), q.Name, err))
				continue
			}
			actions = append(actions, a)
		}
	}
	if len(bad) > 0 {
		return nil, nil, fmt.Errorf("nothing was scaled:\n  %s", strings.Join(bad, "\n  "))
	}
	return s.run(ctx, req, batch{
		b: b, actions: actions, dryRun: in.DryRun, confirm: in.Confirm,
		headline: fmt.Sprintf("Scale %d object(s) to %d replicas in context %q?", len(actions), in.Replicas, b.Name),
	})
}

// scaleAction reads the workload, checks currentReplicas against its scale,
// and prepares the scale patch.
func scaleAction(ctx context.Context, q kube.Query, current *int32, patch []byte) (action, error) {
	live, err := q.Get(ctx)
	if err != nil {
		return action{}, err
	}
	if current != nil {
		sc, err := q.Client().Get(ctx, q.Name, metav1.GetOptions{}, "scale")
		if err != nil {
			return action{}, q.WrapErr(err)
		}
		have, _, _ := unstructured.NestedInt64(sc.Object, "spec", "replicas")
		if have != int64(*current) {
			return action{}, fmt.Errorf("expected replicas to be %d, was %d", *current, have)
		}
		// Make the precondition atomic: the patch fails if the scale changed since.
		patch = fmt.Appendf(nil, `{"metadata":{"resourceVersion":%q},%s`, sc.GetResourceVersion(), patch[1:])
	}
	ref := kube.KindRef(q.Kind) + "/" + q.Name
	return action{
		q: q, label: objLabel(q), verb: "patch", sub: "scale", live: live,
		do: func(ctx context.Context, dryRun bool) (outcome, error) {
			opts := patchOptions(dryRun)
			after, err := q.Client().Patch(ctx, q.Name, types.MergePatchType, patch, opts, "scale")
			if err != nil {
				return outcome{}, fmt.Errorf("%s: %w", ref, q.WrapErr(err))
			}
			return outcome{line: ref + " scaled" + dryRunSuffix(dryRun), after: after}, nil
		},
	}, nil
}
