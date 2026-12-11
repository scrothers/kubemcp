package write

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools/read"
)

// rollouts is the rollout tool's write actions. The read package registers
// the tool; these check the write gate themselves.
type rollouts struct{ s *Tools }

var _ read.RolloutWriter = rollouts{}

// restartedAtAnnotation is the pod template annotation kubectl rollout
// restart sets.
const restartedAtAnnotation = "kubectl.kubernetes.io/restartedAt"

// undoSkippedAnnotations are the Deployment annotations a rollback keeps
// rather than copies from the ReplicaSet, as kubectl rollout undo does.
var undoSkippedAnnotations = map[string]bool{
	"kubectl.kubernetes.io/last-applied-configuration": true,
	read.RevisionAnnotation:                            true,
	"deployment.kubernetes.io/revision-history":        true,
	"deployment.kubernetes.io/desired-replicas":        true,
	"deployment.kubernetes.io/max-replicas":            true,
	"deprecated.deployment.rollback.to":                true,
}

func patchOptions(dryRun bool) metav1.PatchOptions {
	opts := metav1.PatchOptions{FieldManager: tools.FieldManager}
	if dryRun {
		opts.DryRun = []string{metav1.DryRunAll}
	}
	return opts
}

func ref(q kube.Query) string { return kube.KindRef(q.Kind) + "/" + q.Name }

// rolloutVerbs are the confirmation's verb for each action.
var rolloutVerbs = map[string]string{"restart": "Restart", "undo": "Roll back", "pause": "Pause", "resume": "Resume"}

// Write runs a rollout action on every workload w names, as one confirmed
// change. Without dryRun it needs a context --allow-write covers.
func (r rollouts) Write(ctx context.Context, req *mcp.CallToolRequest, w read.RolloutWrite) (*mcp.CallToolResult, error) {
	if len(w.Queries) == 0 {
		return nil, fmt.Errorf("%w: rollout %s needs a workload", kube.ErrArgs, w.Action)
	}
	b := w.Queries[0].Backend
	if !w.DryRun {
		if err := r.s.Clusters.CheckWritable(b.Name); err != nil {
			return nil, err
		}
	}
	actions := make([]action, 0, len(w.Queries))
	var bad []string
	for _, q := range w.Queries {
		a, err := r.action(ctx, q, w)
		if err != nil {
			bad = append(bad, err.Error())
			continue
		}
		actions = append(actions, a)
	}
	if len(bad) > 0 {
		return nil, fmt.Errorf("nothing was changed:\n  %s", strings.Join(bad, "\n  "))
	}
	res, _, err := r.s.run(ctx, req, batch{
		b: b, actions: actions, dryRun: w.DryRun, confirm: w.Confirm,
		headline: headlineFor(rolloutVerbs[w.Action], len(actions), "workload(s)", b.Name),
	})
	return res, err
}

// action prepares one workload's write: it reads the workload and works out
// the patch, or says there is nothing to do.
func (r rollouts) action(ctx context.Context, q kube.Query, w read.RolloutWrite) (action, error) {
	obj, err := q.Get(ctx)
	if err != nil {
		return action{}, err
	}
	paused, _, _ := unstructured.NestedBool(obj.Object, "spec", "paused")
	var (
		pt      types.PatchType
		body    []byte
		verb    string
		skip    string
		summary func(dryRun bool) string
	)
	switch w.Action {
	case "restart":
		if q.Kind.GVK.Kind == "Deployment" && paused {
			return action{}, fmt.Errorf("can't restart paused deployment %s (run rollout resume first)", ref(q))
		}
		pt, verb = types.MergePatchType, "restarted"
		body = fmt.Appendf(nil, `{"spec":{"template":{"metadata":{"annotations":{%q:%q}}}}}`, restartedAtAnnotation, r.s.Now().Format(time.RFC3339))
	case "pause", "resume":
		if q.Kind.GVK.Kind != "Deployment" {
			return action{}, fmt.Errorf("%s: pause and resume apply to deployments only", ref(q))
		}
		want := w.Action == "pause"
		verb = map[bool]string{true: "paused", false: "resumed"}[want]
		if paused == want {
			skip = ref(q) + " already " + verb
		}
		pt, body = types.MergePatchType, fmt.Appendf(nil, `{"spec":{"paused":%t}}`, want)
	case "undo":
		pt, body, skip, summary, err = r.undoPatch(ctx, q, obj, w.Revision, paused)
		if err != nil {
			return action{}, err
		}
	}
	if skip != "" {
		return action{q: q, skip: skip}, nil
	}
	return action{
		q: q, label: objLabel(q), verb: "patch", live: obj,
		do: func(ctx context.Context, dryRun bool) (outcome, error) {
			after, err := q.Client().Patch(ctx, q.Name, pt, body, patchOptions(dryRun))
			if err != nil {
				return outcome{}, fmt.Errorf("%s: %w", ref(q), q.WrapErr(err))
			}
			line := ref(q) + " " + verb + dryRunSuffix(dryRun)
			if summary != nil {
				line = summary(dryRun)
			}
			return outcome{line: line, after: after}, nil
		},
	}, nil
}

// undoPatch works out how to roll a workload back to a revision (0 for the
// previous), as kubectl rollout undo does: a Deployment takes the
// ReplicaSet's template and annotations; a StatefulSet or DaemonSet takes
// the ControllerRevision's patch. It returns skip when the workload already
// matches.
func (r rollouts) undoPatch(ctx context.Context, q kube.Query, obj *unstructured.Unstructured, toRevision int64, paused bool) (pt types.PatchType, body []byte, skip string, summary func(bool) string, err error) {
	if paused {
		return "", nil, "", nil, fmt.Errorf("%s is paused: resume it before rolling back", ref(q))
	}
	revs, err := r.s.read.Revisions(ctx, q, obj)
	if err != nil {
		return "", nil, "", nil, err
	}
	rev, err := read.FindRevision(revs, toRevision)
	if err != nil {
		return "", nil, "", nil, err
	}
	current, _, _ := unstructured.NestedMap(obj.Object, "spec", "template")
	if reflect.DeepEqual(current, rev.Template) {
		return "", nil, fmt.Sprintf("%s skipped rollback (current template already matches revision %d)", ref(q), rev.Number), nil, nil
	}
	if q.Kind.GVK.Kind == "Deployment" {
		pt = types.JSONPatchType
		body, err = deploymentRollback(obj, rev)
	} else {
		pt = types.StrategicMergePatchType
		body, err = json.Marshal(rev.Source.Object["data"])
	}
	if err != nil {
		return "", nil, "", nil, fmt.Errorf("%s: rollback patch: %w", ref(q), err)
	}
	summary = func(dryRun bool) string {
		return fmt.Sprintf("%s rolled back to revision %d%s (images %s → %s)", ref(q), rev.Number, dryRunSuffix(dryRun),
			read.TemplateImages(current), read.TemplateImages(rev.Template))
	}
	return pt, body, "", summary, nil
}

// deploymentRollback is the JSON patch that restores a Deployment's
// template and annotations from a ReplicaSet revision.
func deploymentRollback(obj *unstructured.Unstructured, rev read.Revision) ([]byte, error) {
	annotations := map[string]string{}
	for k, v := range obj.GetAnnotations() {
		if undoSkippedAnnotations[k] {
			annotations[k] = v
		}
	}
	for k, v := range rev.Source.GetAnnotations() {
		if !undoSkippedAnnotations[k] {
			annotations[k] = v
		}
	}
	return json.Marshal([]map[string]any{
		{"op": "replace", "path": "/spec/template", "value": rev.Template},
		{"op": "replace", "path": "/metadata/annotations", "value": annotations},
	})
}
