package read

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/registry"
)

// maxRolloutWait caps how long rollout status waits.
const maxRolloutWait = 5 * time.Minute

const rolloutDescription = "Like `kubectl rollout`: action status reports whether a deployment, statefulset or " +
	"daemonset has finished rolling out (with timeout, waits up to that long, at most 5m); action history lists " +
	"its revisions with their change causes and images (with revision, that revision's pod template). " +
	"resource: `deploy/web`."

const rolloutWriteNote = " Write actions: restart triggers a rolling restart; undo rolls back to the previous " +
	"revision, or to revision; pause and resume stop and restart a deployment's rollouts. All take dryRun."

// errRolloutFailed marks a rollout that can't finish without intervention.
var errRolloutFailed = errors.New("rollout failed")

// RolloutInput is the rollout tool's input.
type RolloutInput struct {
	Context   string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Action    string `json:"action" jsonschema:"status or history; with --allow-write also restart, undo, pause or resume"`
	Resource  string `json:"resource" jsonschema:"TYPE/NAME or TYPE NAME of deployments, statefulsets or daemonsets"`
	Namespace string `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	Timeout   string `json:"timeout,omitempty" jsonschema:"status: wait up to this long (e.g. 2m) for the rollout to finish"`
	Revision  int64  `json:"revision,omitempty" jsonschema:"history: show this revision's pod template; undo: --to-revision, the revision to roll back to (default the previous)"`
	DryRun    bool   `json:"dryRun,omitempty" jsonschema:"restart, undo, pause, resume: server-side dry run"`
	Confirm   bool   `json:"confirm,omitempty" jsonschema:"restart, undo, pause, resume: set after the user approves, for clients without confirmation prompts"`
}

var rolloutKinds = map[string]bool{
	"apps/Deployment": true, "apps/StatefulSet": true, "apps/DaemonSet": true,
}

// RolloutWriter changes one workload's rollout. The write tools supply
// it; without one, rollout only reads status and history.
type RolloutWriter interface {
	// Write runs a rollout write on every workload of a call as one
	// change: one preflight and one confirmation. It returns the user's
	// confirmation request instead of a result while one is pending.
	Write(ctx context.Context, req *mcp.CallToolRequest, w RolloutWrite) (*mcp.CallToolResult, error)
}

// RolloutWrite is one call of a rollout write action.
type RolloutWrite struct {
	Action   string // restart, undo, pause or resume
	Queries  []kube.Query
	Revision int64 // undo: the revision to roll back to, or 0 for the previous
	DryRun   bool
	Confirm  bool
}

// RegisterRollout registers the rollout tool: read actions only when w is
// nil, otherwise with w's write actions too.
func (s *Tools) RegisterRollout(srv *mcp.Server, w RolloutWriter) {
	if w == nil {
		tools.Add(srv, s.Prefix, "rollout", rolloutDescription, tools.ReadOnly(), s.Rollout)
		return
	}
	tools.Add(srv, s.Prefix, "rollout", rolloutDescription+rolloutWriteNote, &mcp.ToolAnnotations{DestructiveHint: tools.Ptr(false)}, s.rollout(w))
}

// Rollout is the read-only rollout handler: actions status and history.
func (s *Tools) Rollout(ctx context.Context, req *mcp.CallToolRequest, in RolloutInput) (*mcp.CallToolResult, any, error) {
	return s.rollout(nil)(ctx, req, in)
}

func (s *Tools) rollout(w RolloutWriter) mcp.ToolHandlerFor[RolloutInput, any] {
	return func(ctx context.Context, req *mcp.CallToolRequest, in RolloutInput) (*mcp.CallToolResult, any, error) {
		return s.runRollout(ctx, req, in, w)
	}
}

func (s *Tools) runRollout(ctx context.Context, req *mcp.CallToolRequest, in RolloutInput, w RolloutWriter) (*mcp.CallToolResult, any, error) {
	switch in.Action {
	case "status", "history":
	case "restart", "undo", "pause", "resume":
		if w == nil {
			return nil, nil, fmt.Errorf("rollout %s changes the cluster; start kubemcp with --allow-write", in.Action)
		}
	default:
		return nil, nil, fmt.Errorf("%w: action %q: want status, history, restart, undo, pause or resume", kube.ErrArgs, in.Action)
	}
	var wait time.Duration
	if in.Timeout != "" {
		d, err := time.ParseDuration(in.Timeout)
		if err != nil {
			return nil, nil, fmt.Errorf("timeout: %w", err)
		}
		wait = min(d, maxRolloutWait)
	}
	b, targets, err := s.Clusters.NamedTargets(ctx, in.Context, in.Resource, "rollout")
	if err != nil {
		return nil, nil, err
	}
	for _, t := range targets {
		if !rolloutKinds[t.Kind.GVK.Group+"/"+t.Kind.GVK.Kind] {
			return nil, nil, fmt.Errorf("%s: rollout supports deployments, statefulsets and daemonsets", t.Kind.Resource)
		}
	}

	prog := tools.NewProgress(req, wait)
	deadline := time.Now().Add(wait) // wall time, shared by every target: s.Now is for rendering
	var out strings.Builder
	failed := false
	var writes []kube.Query
	for _, t := range targets {
		base := kube.Query{Backend: b, Kind: t.Kind, Namespace: kube.NamespaceFor(b, t.Kind, in.Namespace, false)}
		for _, q := range t.Queries(base) {
			var line string
			var err error
			switch in.Action {
			case "restart", "undo", "pause", "resume":
				writes = append(writes, q)
				continue
			case "history":
				line, err = s.rolloutHistory(ctx, q, in.Revision)
			default:
				line, err = s.waitRollout(ctx, q, deadline, prog)
			}
			if err != nil {
				failed = true
				line = "Error: " + err.Error()
			}
			out.WriteString(strings.TrimSuffix(line, "\n") + "\n")
		}
	}
	if len(writes) > 0 {
		res, err := w.Write(ctx, req, RolloutWrite{Action: in.Action, Queries: writes, Revision: in.Revision, DryRun: in.DryRun, Confirm: in.Confirm})
		return res, nil, err
	}
	res := tools.Text(out.String())
	res.IsError = failed
	return res, nil, nil
}

// waitRollout reports rollout status, polling until done or deadline,
// which all of a call's targets share.
func (s *Tools) waitRollout(ctx context.Context, q kube.Query, deadline time.Time, prog *tools.Progress) (string, error) {
	ticker := time.NewTicker(s.Poll)
	defer ticker.Stop()
	var msg string
	for {
		obj, err := q.Get(ctx)
		switch {
		case kube.Transient(err) && time.Now().Before(deadline):
			// Keep watching through throttling and server hiccups.
			prog.Report(ctx, "retrying after: "+err.Error())
		case err != nil:
			return msg, err
		default:
			var done bool
			if msg, done, err = rolloutStatus(q.Kind, obj); err != nil || done || !time.Now().Before(deadline) {
				return msg, err
			}
			prog.Report(ctx, msg)
		}
		select {
		case <-ctx.Done():
			return msg, ctx.Err()
		case <-ticker.C:
		}
	}
}

// rolloutStatus mirrors kubectl's status viewers: a message, whether the
// rollout is complete, and an error if it has failed.
func rolloutStatus(k registry.Kind, obj *unstructured.Unstructured) (string, bool, error) {
	name := obj.GetName()
	i := func(path ...string) int64 {
		v, _, _ := unstructured.NestedInt64(obj.Object, path...)
		return v
	}
	if obj.GetGeneration() > i("status", "observedGeneration") {
		return fmt.Sprintf("Waiting for %s %q spec update to be observed...", strings.ToLower(k.GVK.Kind), name), false, nil
	}
	switch k.GVK.Kind {
	case "Deployment":
		return deploymentStatus(obj, name, i)
	case "StatefulSet":
		return statefulSetStatus(obj, i)
	default:
		return daemonSetStatus(obj, name, i)
	}
}

func deploymentStatus(obj *unstructured.Unstructured, name string, i func(...string) int64) (string, bool, error) {
	conds, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	for _, c := range conds {
		if m, ok := c.(map[string]any); ok && m["type"] == "Progressing" && m["reason"] == "ProgressDeadlineExceeded" {
			return "", false, fmt.Errorf("%w: deployment %q exceeded its progress deadline", errRolloutFailed, name)
		}
	}
	want := i("spec", "replicas")
	if _, found, _ := unstructured.NestedInt64(obj.Object, "spec", "replicas"); !found {
		want = 1
	}
	updated, replicas, available := i("status", "updatedReplicas"), i("status", "replicas"), i("status", "availableReplicas")
	prefix := fmt.Sprintf("Waiting for deployment %q rollout to finish: ", name)
	switch {
	case updated < want:
		return fmt.Sprintf("%s%d out of %d new replicas have been updated...", prefix, updated, want), false, nil
	case replicas > updated:
		return fmt.Sprintf("%s%d old replicas are pending termination...", prefix, replicas-updated), false, nil
	case available < updated:
		return fmt.Sprintf("%s%d of %d updated replicas are available...", prefix, available, updated), false, nil
	}
	return fmt.Sprintf("deployment %q successfully rolled out", name), true, nil
}

func statefulSetStatus(obj *unstructured.Unstructured, i func(...string) int64) (string, bool, error) {
	if t, _, _ := unstructured.NestedString(obj.Object, "spec", "updateStrategy", "type"); t == "OnDelete" {
		return "", false, fmt.Errorf("%w: rollout status is only available for RollingUpdate strategy type", kube.ErrArgs)
	}
	want := i("spec", "replicas")
	if _, found, _ := unstructured.NestedInt64(obj.Object, "spec", "replicas"); !found {
		want = 1
	}
	if ready := i("status", "readyReplicas"); ready < want {
		return fmt.Sprintf("Waiting for %d pods to be ready...", want-ready), false, nil
	}
	updated := i("status", "updatedReplicas")
	if partition, found, _ := unstructured.NestedInt64(obj.Object, "spec", "updateStrategy", "rollingUpdate", "partition"); found && partition > 0 {
		if updated < want-partition {
			return fmt.Sprintf("Waiting for partitioned roll out to finish: %d out of %d new pods have been updated...", updated, want-partition), false, nil
		}
		return fmt.Sprintf("partitioned roll out complete: %d new pods have been updated...", updated), true, nil
	}
	current, _, _ := unstructured.NestedString(obj.Object, "status", "currentRevision")
	target, _, _ := unstructured.NestedString(obj.Object, "status", "updateRevision")
	if current != target {
		return fmt.Sprintf("waiting for statefulset rolling update to complete %d pods at revision %s...", updated, target), false, nil
	}
	return fmt.Sprintf("statefulset rolling update complete %d pods at revision %s...", i("status", "currentReplicas"), current), true, nil
}

func daemonSetStatus(obj *unstructured.Unstructured, name string, i func(...string) int64) (string, bool, error) {
	if t, _, _ := unstructured.NestedString(obj.Object, "spec", "updateStrategy", "type"); t == "OnDelete" {
		return "", false, fmt.Errorf("%w: rollout status is only available for RollingUpdate strategy type", kube.ErrArgs)
	}
	desired, updated, available := i("status", "desiredNumberScheduled"), i("status", "updatedNumberScheduled"), i("status", "numberAvailable")
	prefix := fmt.Sprintf("Waiting for daemon set %q rollout to finish: ", name)
	switch {
	case updated < desired:
		return fmt.Sprintf("%s%d out of %d new pods have been updated...", prefix, updated, desired), false, nil
	case available < desired:
		return fmt.Sprintf("%s%d of %d updated pods are available...", prefix, available, desired), false, nil
	}
	return fmt.Sprintf("daemon set %q successfully rolled out", name), true, nil
}
