package write

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/scrothers/kubemcp/internal/impact"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

const drainDescription = "Like `kubectl drain NODE`: cordon a node, then evict its pods through the Eviction API, " +
	"which honors PodDisruptionBudgets (a blocked eviction is retried until timeout), and wait for them to go. " +
	"DaemonSet pods are skipped by default (ignoreDaemonsets: false refuses instead); mirror pods are always " +
	"skipped. As in kubectl, pods without a controller need force (they won't come back) and pods with emptyDir " +
	"volumes need deleteEmptydirData (the data is lost); otherwise drain stops before changing anything, leaving " +
	"the node uncordoned. Pods already terminating are waited for, not evicted again. Asks for confirmation " +
	"(before cordoning) unless dryRun. uncordon undoes it."

// Drain defaults and limits.
const (
	defaultDrainTimeout = 5 * time.Minute
	maxDrainTimeout     = 10 * time.Minute
	maxDrainPods        = 5000
)

type drainInput struct {
	Context            string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Node               string `json:"node" jsonschema:"the node to drain"`
	PodSelector        string `json:"podSelector,omitempty" jsonschema:"--pod-selector: only evict pods matching this label selector"`
	IgnoreDaemonsets   *bool  `json:"ignoreDaemonsets,omitempty" jsonschema:"--ignore-daemonsets: skip DaemonSet-managed pods (default true); false refuses to drain a node running them"`
	DeleteEmptydirData bool   `json:"deleteEmptydirData,omitempty" jsonschema:"--delete-emptydir-data: evict pods using emptyDir volumes, losing that data"`
	Force              bool   `json:"force,omitempty" jsonschema:"--force: also delete pods no controller manages; they are gone for good"`
	GracePeriod        *int64 `json:"gracePeriod,omitempty" jsonschema:"--grace-period: seconds each pod gets to stop (default: the pod's own)"`
	Timeout            string `json:"timeout,omitempty" jsonschema:"--timeout: how long to keep evicting and waiting (default 5m, max 10m)"`
	DisableEviction    bool   `json:"disableEviction,omitempty" jsonschema:"--disable-eviction: delete pods directly, bypassing PodDisruptionBudgets"`
	DryRun             bool   `json:"dryRun,omitempty" jsonschema:"server-side dry run: report what would be evicted without cordoning or evicting"`
	Confirm            bool   `json:"confirm,omitempty" jsonschema:"set after the user approves the drain, for clients without confirmation prompts"`
}

func (in drainInput) writeContext() (string, bool) { return in.Context, !in.DryRun }

// drainPod is one pod drain evicts, and how far it got.
type drainPod struct {
	obj     unstructured.Unstructured
	evicted bool   // the eviction (or delete) was accepted, or the pod was already terminating
	lastErr string // why the last eviction was refused, e.g. a PodDisruptionBudget
	// terminating marks a pod that was already being deleted: it is waited
	// for, never evicted again.
	terminating bool
}

func (p *drainPod) ref() string { return p.obj.GetNamespace() + "/" + p.obj.GetName() }

func (s *Tools) drain(ctx context.Context, req *mcp.CallToolRequest, in drainInput) (*mcp.CallToolResult, any, error) {
	if in.Node == "" {
		return nil, nil, fmt.Errorf("%w: node is required", kube.ErrArgs)
	}
	wait, err := boundedDuration(in.Timeout, defaultDrainTimeout, maxDrainTimeout)
	if err != nil {
		return nil, nil, err
	}
	b, nodeKind, err := s.Clusters.Resolve(ctx, in.Context, "nodes")
	if err != nil {
		return nil, nil, err
	}
	podKind, err := kube.ServedPods(b)
	if err != nil {
		return nil, nil, err
	}
	// Look before touching: the node must exist, and its pods are classified
	// first, so a refusal or a declined confirmation leaves it uncordoned.
	nodeQ := kube.Query{Backend: b, Kind: nodeKind, Name: in.Node}
	if _, err := nodeQ.Get(ctx); err != nil {
		return nil, nil, err
	}
	pods, _, err := kube.ListAll(ctx, kube.Query{Backend: b, Kind: podKind}.Client(),
		metav1.ListOptions{FieldSelector: "spec.nodeName=" + in.Node, LabelSelector: in.PodSelector}, maxDrainPods)
	if err != nil {
		return nil, nil, fmt.Errorf("pods on node %s: %w", in.Node, b.Explain(err))
	}
	var out strings.Builder
	evict, skipped, blockers := classifyDrain(pods, in)
	var notes strings.Builder
	for _, sk := range skipped {
		notes.WriteString("Skipping " + sk + "\n")
	}
	if len(blockers) > 0 {
		out.WriteString(notes.String())
		out.WriteString("Cannot drain: nothing was changed; no pod was evicted and the node was left as it was.\n")
		for _, bl := range blockers {
			out.WriteString("  " + bl + "\n")
		}
		res := tools.Text(out.String())
		res.IsError = true
		return res, nil, nil
	}
	podQ := kube.Query{Backend: b, Kind: podKind}
	pf := s.newPreflight(b)
	if proceed, ask, err := s.drainPreflight(ctx, req, pf, nodeQ, podQ, evict, pods, in); !proceed {
		return ask, nil, err
	}
	line, err := setUnschedulable(ctx, nodeQ, true, in.DryRun)
	if err != nil {
		return nil, nil, err
	}
	out.WriteString(line + "\n" + notes.String())
	if len(evict) == 0 {
		fmt.Fprintf(&out, "node/%s drained%s (no pods to evict)\n", in.Node, dryRunSuffix(in.DryRun))
		res := tools.Text(out.String())
		pf.appendTo(res)
		return res, nil, nil
	}
	res, _, err := s.evictAll(ctx, req, podQ, evict, in, wait, &out)
	if res != nil {
		pf.appendTo(res)
	}
	return res, nil, err
}

// classifyDrain sorts a node's pods as kubectl drain does: pods to
// evict, pods skipped (and why), and pods that block the drain without a
// flag (and which).
func classifyDrain(pods []unstructured.Unstructured, in drainInput) (evict []*drainPod, skipped, blockers []string) {
	ignoreDS := in.IgnoreDaemonsets == nil || *in.IgnoreDaemonsets
	for _, p := range pods {
		ref := "pod " + p.GetNamespace() + "/" + p.GetName()
		if _, mirror := p.GetAnnotations()["kubernetes.io/config.mirror"]; mirror {
			skipped = append(skipped, ref+": mirror pod (the kubelet manages it)")
			continue
		}
		phase, _, _ := unstructured.NestedString(p.Object, "status", "phase")
		finished := phase == "Succeeded" || phase == "Failed"
		ctrl := controllerOf(&p)
		if ctrl != nil && ctrl.Kind == "DaemonSet" && !finished {
			if ignoreDS {
				skipped = append(skipped, ref+": managed by DaemonSet "+ctrl.Name)
			} else {
				blockers = append(blockers, ref+" is managed by DaemonSet "+ctrl.Name+" (set ignoreDaemonsets to skip it)")
			}
			continue
		}
		var why []string
		if ctrl == nil && !finished && !in.Force {
			why = append(why, "has no controller (set force to delete it; it won't be recreated)")
		}
		if usesEmptyDir(&p) && !finished && !in.DeleteEmptydirData {
			why = append(why, "uses emptyDir volumes (set deleteEmptydirData; their data is lost)")
		}
		if len(why) > 0 {
			blockers = append(blockers, ref+" "+strings.Join(why, " and "))
			continue
		}
		terminating := p.GetDeletionTimestamp() != nil
		evict = append(evict, &drainPod{obj: p, evicted: terminating, terminating: terminating})
	}
	return evict, skipped, blockers
}

func controllerOf(p *unstructured.Unstructured) *metav1.OwnerReference {
	for _, ref := range p.GetOwnerReferences() {
		if ref.Controller != nil && *ref.Controller {
			return &ref
		}
	}
	return nil
}

func usesEmptyDir(p *unstructured.Unstructured) bool {
	vols, _, _ := unstructured.NestedSlice(p.Object, "spec", "volumes")
	for _, v := range vols {
		if m, ok := v.(map[string]any); ok && m["emptyDir"] != nil {
			return true
		}
	}
	return false
}

// maxDryRunEvictions is how many pods the preflight dry-runs evictions for.
const maxDryRunEvictions = 100

// drainPreflight is a drain's preflight: RBAC, a server-side dry run of the
// cordon and the evictions, the impact on the pods' budgets, and the
// confirmation (unless dryRun). It reports whether to go on; if not, ask is
// the confirmation request, or err says why.
func (s *Tools) drainPreflight(ctx context.Context, req *mcp.CallToolRequest, pf *preflight, nodeQ, podQ kube.Query, evict []*drainPod, nodePods []unstructured.Unstructured, in drainInput) (bool, *mcp.CallToolResult, error) {
	if err := pf.checkAccess(ctx, drainAccess(nodeQ, podQ, evict, in)); err != nil {
		return false, nil, err
	}
	if !in.DryRun {
		if err := s.drainDryRun(ctx, pf, nodeQ, podQ, evict, in); err != nil {
			return false, nil, err
		}
	}
	actx, cancel := context.WithTimeout(ctx, relatedBudget)
	byNS := map[string][]*unstructured.Unstructured{}
	for _, p := range evict {
		byNS[p.obj.GetNamespace()] = append(byNS[p.obj.GetNamespace()], &p.obj)
	}
	for ns, pods := range byNS {
		pf.add(impact.Eviction(pf.list(actx, "policy", "PodDisruptionBudget", ns), pods, !in.DisableEviction))
	}
	all := make([]*unstructured.Unstructured, len(nodePods))
	for i := range nodePods {
		all[i] = &nodePods[i]
	}
	pf.add(impact.Cordon(in.Node, true, all))
	cancel()
	if in.DryRun {
		return true, nil, nil
	}
	return s.confirm(req, drainMessage(pf, podQ.Backend.Name, in.Node, evict, in), nil, in.Confirm)
}

// drainAccess lists the RBAC a drain needs: cordoning the node, and
// evicting (or deleting) pods in each namespace they are in.
func drainAccess(nodeQ, podQ kube.Query, evict []*drainPod, in drainInput) []access {
	checks := []access{{verb: "patch", q: nodeQ}}
	seen := map[string]bool{}
	for _, p := range evict {
		ns := p.obj.GetNamespace()
		if seen[ns] {
			continue
		}
		seen[ns] = true
		q := podQ
		q.Namespace = ns
		if in.DisableEviction {
			checks = append(checks, access{verb: "delete", q: q})
		} else {
			checks = append(checks, access{verb: "create", sub: "eviction", q: q})
		}
	}
	return checks
}

// drainDryRun dry-runs the cordon and each eviction on the server. A
// rejection (admission, RBAC) is an error; an eviction a budget refuses
// right now is a finding, since a drain waits and retries those.
func (s *Tools) drainDryRun(ctx context.Context, pf *preflight, nodeQ, podQ kube.Query, evict []*drainPod, in drainInput) error {
	if _, err := setUnschedulable(ctx, nodeQ, true, true); err != nil {
		return fmt.Errorf("the server-side dry run was rejected, so nothing was changed:\n  %w", err)
	}
	dry := in
	dry.DryRun = true
	var (
		mu       sync.Mutex
		wg       sync.WaitGroup
		refused  int
		rejected []string
		sem      = make(chan struct{}, drainParallelism)
	)
	for _, p := range evict[:min(len(evict), maxDryRunEvictions)] {
		if p.terminating {
			continue
		}
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			q := podQ
			q.Namespace, q.Name = p.obj.GetNamespace(), p.obj.GetName()
			err := evictPod(ctx, q, p.obj.GetUID(), dry)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil, apierrors.IsNotFound(err), kube.Transient(err):
			case apierrors.IsTooManyRequests(err):
				refused++
			default:
				rejected = append(rejected, fmt.Sprintf("pod %s: %v", p.ref(), q.WrapErr(err)))
			}
		}()
	}
	wg.Wait()
	if len(rejected) > 0 {
		slices.Sort(rejected)
		return fmt.Errorf("the server-side dry run was rejected, so nothing was changed:\n  %s", strings.Join(rejected, "\n  "))
	}
	if refused > 0 {
		pf.add([]impact.Finding{{Level: impact.Risk, Text: fmt.Sprintf("%d pod(s) can't be evicted right now because a PodDisruptionBudget refuses: the drain waits for them and may time out", refused)}})
	}
	if len(evict) > maxDryRunEvictions {
		pf.note("evictions were dry-run for the first %d pods only", maxDryRunEvictions)
	}
	return nil
}

// drainMessage describes a drain for confirmation. The text keys the
// user's answer, so it names every input that changes the blast radius.
func drainMessage(pf *preflight, contextName, node string, pods []*drainPod, in drainInput) string {
	refs := make([]string, 0, len(pods))
	for _, p := range pods {
		refs = append(refs, p.ref())
	}
	headline := fmt.Sprintf("Drain node %s in context %s, evicting %d pod(s)?", node, contextName, len(refs))
	var opts []string
	if in.DisableEviction {
		opts = append(opts, "disableEviction: deletes pods directly, bypassing PodDisruptionBudgets")
	}
	if in.Force {
		opts = append(opts, "force: also deletes pods no controller manages; they are gone for good")
	}
	if in.DeleteEmptydirData {
		opts = append(opts, "deleteEmptydirData: emptyDir data is lost")
	}
	if in.GracePeriod != nil {
		opts = append(opts, fmt.Sprintf("gracePeriod: %d seconds", *in.GracePeriod))
	}
	if len(opts) > 0 {
		opts = []string{"Options: " + strings.Join(opts, "; ")}
	}
	return pf.message(headline, refs, opts)
}

// evictAll evicts pods until every one is gone or wait elapses,
// retrying evictions a PodDisruptionBudget refuses.
func (s *Tools) evictAll(ctx context.Context, req *mcp.CallToolRequest, pods kube.Query, pending []*drainPod, in drainInput, wait time.Duration, out *strings.Builder) (*mcp.CallToolResult, any, error) {
	prog := tools.NewProgress(req, wait)
	deadline := time.Now().Add(wait)
	ticker := time.NewTicker(s.Poll)
	defer ticker.Stop()
	verb := "evicted"
	if in.DisableEviction {
		verb = "deleted"
	}
	failed := false
	slices.SortFunc(pending, func(a, b *drainPod) int { return cmp.Compare(a.ref(), b.ref()) })
	for {
		results := s.drainPass(ctx, pods, pending, in, deadline)
		var left []*drainPod
		for i, p := range pending {
			switch r := results[i]; {
			case r.err != nil && ctx.Err() == nil:
				failed = true
				fmt.Fprintf(out, "Error: pod %s: %v\n", p.ref(), r.err)
			case r.err != nil:
				// The call was canceled: not this pod's failure.
			case r.done && p.terminating:
				fmt.Fprintf(out, "pod %s was already terminating; it is gone\n", p.ref())
			case r.done:
				fmt.Fprintf(out, "pod %s %s%s\n", p.ref(), verb, dryRunSuffix(in.DryRun))
			default:
				left = append(left, p)
			}
		}
		if err := ctx.Err(); err != nil {
			note := ""
			if !in.DryRun {
				note = fmt.Sprintf("; node/%s stays cordoned, uncordon it to undo", in.Node)
			}
			return nil, nil, fmt.Errorf("%sdrain interrupted with %d pod(s) left: %w%s", out.String(), len(left), err, note)
		}
		pending = left
		if len(pending) == 0 {
			break
		}
		if !time.Now().Before(deadline) {
			fmt.Fprintf(out, "Error: timed out after %s with %d pod(s) left:\n", wait, len(pending))
			for _, p := range pending {
				fmt.Fprintf(out, "  %s: %s\n", p.ref(), cmp.Or(p.lastErr, "still terminating"))
			}
			fmt.Fprintf(out, "node/%s stays cordoned; retry, raise timeout, or uncordon it to undo.\n", in.Node)
			res := tools.Text(out.String())
			res.IsError = true
			return res, nil, nil
		}
		prog.Report(ctx, fmt.Sprintf("%d pod(s) left on node %s", len(pending), in.Node))
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-ticker.C:
		}
	}
	if !failed {
		fmt.Fprintf(out, "node/%s drained%s\n", in.Node, dryRunSuffix(in.DryRun))
	}
	res := tools.Text(out.String())
	res.IsError = failed
	return res, nil, nil
}

// drainParallelism bounds how many pods one pass handles at once.
const drainParallelism = 10

// stepResult is how far one pod got in a pass.
type stepResult struct {
	done bool
	err  error
}

// drainPass steps every pending pod, drainParallelism at a time. Each
// goroutine owns its pod's state; results come back in pods' order. Pods
// not reached before ctx ends or the deadline passes stay unfinished.
func (s *Tools) drainPass(ctx context.Context, pods kube.Query, pending []*drainPod, in drainInput, deadline time.Time) []stepResult {
	results := make([]stepResult, len(pending))
	sem := make(chan struct{}, drainParallelism)
	var wg sync.WaitGroup
	for i, p := range pending {
		sem <- struct{}{}
		if ctx.Err() != nil || !time.Now().Before(deadline) {
			<-sem
			continue
		}
		wg.Add(1)
		go func() {
			defer func() { <-sem; wg.Done() }()
			q := pods
			q.Namespace, q.Name = p.obj.GetNamespace(), p.obj.GetName()
			results[i].done, results[i].err = s.drainStep(ctx, q, p, in)
		}()
	}
	wg.Wait()
	return results
}

// drainStep moves one pod along: evict it, or check it is gone. It
// reports whether the pod is done with; an error ends its eviction.
func (s *Tools) drainStep(ctx context.Context, q kube.Query, p *drainPod, in drainInput) (bool, error) {
	if p.terminating && in.DryRun {
		return true, nil // already going; a dry run has nothing to wait for
	}
	if p.evicted {
		cur, err := q.Client().Get(ctx, q.Name, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err), err == nil && cur.GetUID() != p.obj.GetUID():
			return true, nil
		case err != nil && !kube.Transient(err):
			return false, q.WrapErr(err)
		}
		return false, nil
	}
	err := evictPod(ctx, q, p.obj.GetUID(), in)
	switch {
	case err == nil:
		p.evicted = true
		return in.DryRun, nil // a dry run has nothing to wait for
	case apierrors.IsNotFound(err):
		return true, nil
	case apierrors.IsTooManyRequests(err), kube.Transient(err):
		// A PodDisruptionBudget refuses for now (429), or the server
		// hiccupped: try again next round.
		p.lastErr = apiMessage(err)
		return false, nil
	}
	return false, q.WrapErr(err)
}

// evictPod asks for one pod's eviction, or deletes it outright with
// disableEviction, preconditioned on its UID.
func evictPod(ctx context.Context, q kube.Query, uid types.UID, in drainInput) error {
	del := metav1.DeleteOptions{GracePeriodSeconds: in.GracePeriod, Preconditions: &metav1.Preconditions{UID: &uid}}
	if in.DryRun {
		del.DryRun = []string{metav1.DryRunAll}
	}
	if in.DisableEviction {
		return q.Client().Delete(ctx, q.Name, del)
	}
	opts := map[string]any{"preconditions": map[string]any{"uid": string(uid)}}
	if in.GracePeriod != nil {
		opts["gracePeriodSeconds"] = *in.GracePeriod
	}
	if in.DryRun {
		opts["dryRun"] = []any{metav1.DryRunAll}
	}
	eviction := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion":    "policy/v1",
		"kind":          "Eviction",
		"metadata":      map[string]any{"name": q.Name, "namespace": q.Namespace},
		"deleteOptions": opts,
	}}
	create := metav1.CreateOptions{}
	if in.DryRun {
		create.DryRun = []string{metav1.DryRunAll}
	}
	_, err := q.Client().Create(ctx, eviction, create, "eviction")
	return err
}

func apiMessage(err error) string {
	var st apierrors.APIStatus
	if errors.As(err, &st) && st.Status().Message != "" {
		return st.Status().Message
	}
	return err.Error()
}
