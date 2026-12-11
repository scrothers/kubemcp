package write

import (
	"context"
	"fmt"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/impact"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

const deleteDescription = "Like `kubectl delete`: delete objects by name (`pod web-1`, `deploy/web svc/web`), " +
	"by selector, or all of a type (all: true). Always asks the user to confirm, with what the deletion " +
	"takes with it; dryRun previews."

type deleteInput struct {
	Context       string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource      string `json:"resource" jsonschema:"kubectl delete arguments: TYPE [NAME...] or TYPE/NAME..."`
	Namespace     string `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	AllNamespaces bool   `json:"allNamespaces,omitempty" jsonschema:"-A: with selector or all, across all namespaces"`
	Selector      string `json:"selector,omitempty" jsonschema:"-l: delete the objects matching this label selector"`
	All           bool   `json:"all,omitempty" jsonschema:"--all: delete every object of the type in the namespace"`
	Cascade       string `json:"cascade,omitempty" jsonschema:"--cascade: background (default), foreground or orphan"`
	GracePeriod   *int64 `json:"gracePeriod,omitempty" jsonschema:"--grace-period in seconds; 0 deletes immediately"`
	DryRun        bool   `json:"dryRun,omitempty" jsonschema:"server-side dry run: report what would be deleted"`
	Confirm       bool   `json:"confirm,omitempty" jsonschema:"set only after the user has approved this exact deletion"`
}

func (s *Tools) delete(ctx context.Context, req *mcp.CallToolRequest, in deleteInput) (*mcp.CallToolResult, any, error) {
	policy, err := propagation(in.Cascade)
	if err != nil {
		return nil, nil, err
	}
	b, targets, err := s.Clusters.ResolveTargets(ctx, in.Context, in.Resource)
	if err != nil {
		return nil, nil, err
	}
	qs, err := kube.Select(ctx, b, targets, kube.Selection{
		Verb: "delete", Namespace: in.Namespace, AllNamespaces: in.AllNamespaces, Selector: in.Selector, All: in.All,
	})
	if err != nil {
		return nil, nil, err
	}
	if len(qs) == 0 {
		return tools.Text("No resources found.\n"), nil, nil
	}
	actions := make([]action, len(qs))
	for i, q := range qs {
		actions[i] = deleteAction(ctx, q, policy, in.GracePeriod, i < maxAnalyzed)
	}
	return s.run(ctx, req, batch{
		b: b, actions: actions, dryRun: in.DryRun, confirm: in.Confirm,
		headline: headlineFor("Delete", len(actions), "object(s)", b.Name),
		options:  deleteOptions(policy, in.GracePeriod),
		analyze:  analyzeDelete(actions, policy == metav1.DeletePropagationOrphan),
	})
}

// deleteAction prepares one deletion. With read set, it also reads the
// object, so the analysis can tell what its deletion takes with it.
func deleteAction(ctx context.Context, q kube.Query, policy metav1.DeletionPropagation, grace *int64, read bool) action {
	ref := fmt.Sprintf("%s %q", kube.KindRef(q.Kind), q.Name)
	a := action{
		q: q, label: ref + kube.InNamespace(q.Namespace), verb: "delete",
		do: func(ctx context.Context, dryRun bool) (outcome, error) {
			opts := metav1.DeleteOptions{PropagationPolicy: &policy, GracePeriodSeconds: grace}
			if dryRun {
				opts.DryRun = []string{metav1.DryRunAll}
			}
			if err := q.Client().Delete(ctx, q.Name, opts); err != nil {
				return outcome{}, q.WrapErr(err)
			}
			return outcome{line: ref + " deleted" + dryRunSuffix(dryRun)}, nil
		},
	}
	if read {
		// A missing object is the delete's to report.
		if live, err := q.Get(ctx); err == nil {
			a.live = live
		}
	}
	return a
}

// analyzeDelete reports what the deletions take with them: the pods of a
// workload, the data of a claim, the routes to a Service, and the
// PodDisruptionBudgets deleting a pod bypasses.
func analyzeDelete(actions []action, orphan bool) func(context.Context, *preflight, []outcome) {
	return func(ctx context.Context, pf *preflight, _ []outcome) {
		podsByNS := map[string][]*unstructured.Unstructured{}
		for _, a := range actions[:min(len(actions), maxAnalyzed)] {
			live := a.live
			if live == nil {
				continue
			}
			pf.add(impact.DeleteCascade(live, orphan))
			pf.add(impact.GitOps(live))
			ns := live.GetNamespace()
			switch live.GetKind() {
			case "Pod":
				podsByNS[ns] = append(podsByNS[ns], live)
			case "PersistentVolumeClaim":
				volume, _, _ := unstructured.NestedString(live.Object, "spec", "volumeName")
				pv := pf.get(ctx, schema.GroupKind{Kind: "PersistentVolume"}, "", volume)
				pf.add(impact.PVCReclaim(live, pv))
			case "Service":
				pf.add(impact.IngressBackends(live, pf.list(ctx, "networking.k8s.io", "Ingress", ns)))
			}
		}
		for ns, pods := range podsByNS {
			pf.add(impact.Eviction(pf.list(ctx, "policy", "PodDisruptionBudget", ns), pods, false))
		}
		if len(actions) > maxAnalyzed {
			pf.note("only the first %d of %d objects were analyzed for what depends on them", maxAnalyzed, len(actions))
		}
	}
}

func propagation(cascade string) (metav1.DeletionPropagation, error) {
	switch strings.ToLower(cascade) {
	case "", "background", "true":
		return metav1.DeletePropagationBackground, nil
	case "foreground":
		return metav1.DeletePropagationForeground, nil
	case "orphan", "false":
		return metav1.DeletePropagationOrphan, nil
	default:
		return "", fmt.Errorf("%w: cascade %q: want background, foreground or orphan", kube.ErrArgs, cascade)
	}
}

// deleteOptions names the inputs that change what a deletion loses. They
// are part of the confirmation, which keys the user's answer.
func deleteOptions(policy metav1.DeletionPropagation, grace *int64) []string {
	var opts []string
	switch policy {
	case metav1.DeletePropagationOrphan:
		opts = append(opts, "Cascade: orphan (dependents are left behind, not deleted)")
	case metav1.DeletePropagationForeground:
		opts = append(opts, "Cascade: foreground (dependents are deleted first)")
	}
	if grace != nil {
		if *grace == 0 {
			opts = append(opts, "Grace period: 0 (removed immediately, without a graceful shutdown)")
		} else {
			opts = append(opts, fmt.Sprintf("Grace period: %d seconds", *grace))
		}
	}
	return opts
}
