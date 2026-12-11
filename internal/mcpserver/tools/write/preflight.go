package write

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/impact"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

// Preflight limits.
const (
	// relatedBudget bounds the lookups that explain a write's blast radius.
	relatedBudget = 5 * time.Second
	// maxRefs is how many objects a confirmation names before "and N more".
	maxRefs = 20
	// maxAnalyzed is how many objects of one call get RBAC checks and
	// surroundings analysis; the API server still enforces the rest.
	maxAnalyzed = 20
	// maxRelated is how many objects of one related kind are listed.
	maxRelated = 1000
)

// action is one object a write changes.
type action struct {
	q     kube.Query
	label string // how the confirmation names it
	verb  string // the RBAC verb the write needs
	sub   string // the subresource it writes, if any
	// live is the object before the write, when the tool read it.
	live *unstructured.Unstructured
	// lead are lines to print before this object's line.
	lead []string
	// skip, when set, means there is nothing to write; it is the line to
	// report instead.
	skip string
	// do performs the write, as a server-side dry run or for real.
	do func(ctx context.Context, dryRun bool) (outcome, error)
}

// outcome is what one write did.
type outcome struct {
	line  string // what to report
	after *unstructured.Unstructured
	// noopLine, when set, says the write changes nothing: it is reported
	// instead of line and nothing is written or confirmed for it.
	noopLine string
}

// batch is one write tool call: the objects it writes and how to explain
// what that will hit.
type batch struct {
	b        *kube.Backend
	headline string   // the confirmation's first line
	options  []string // lines naming inputs that widen the blast radius
	actions  []action
	// analyze adds findings beyond the per-object analysis, from the
	// dry-run results (outs matches actions).
	analyze func(ctx context.Context, pf *preflight, outs []outcome)
	dryRun  bool
	confirm bool
	// payload is the write's body, which the confirmation is bound to
	// (see confirm).
	payload []byte
}

// headlineFor phrases a confirmation's first line.
func headlineFor(verb string, n int, noun, contextName string) string {
	return fmt.Sprintf("%s %d %s in context %q?", verb, n, noun, contextName)
}

// run is the preflight every object-mutating write goes through:
//
//  1. check RBAC with a SelfSubjectAccessReview; a denial is an error;
//  2. dry-run the exact write on the server; a rejection is an error;
//  3. look at the related objects (budgeted); failures become notes;
//  4. ask the user to confirm, unless this is a dry run;
//  5. write;
//  6. report the impact.
func (s *Tools) run(ctx context.Context, req *mcp.CallToolRequest, bt batch) (*mcp.CallToolResult, any, error) {
	pf := s.newPreflight(bt.b)
	var active []int
	for i, a := range bt.actions {
		if a.skip == "" {
			active = append(active, i)
		}
	}
	if len(active) == 0 {
		return tools.Text(reportLines(bt.actions, nil, nil, bt.dryRun) + "\n"), nil, nil
	}

	var checks []access
	for _, i := range active {
		a := bt.actions[i]
		checks = append(checks, access{verb: a.verb, sub: a.sub, q: a.q})
	}
	if err := pf.checkAccess(ctx, checks); err != nil {
		return nil, nil, err
	}
	outs, err := dryRunAll(ctx, bt.actions)
	if err != nil {
		return nil, nil, err
	}

	actx, cancel := context.WithTimeout(ctx, relatedBudget)
	for _, i := range active {
		pf.change(actx, bt.actions[i].live, outs[i].after)
	}
	if bt.analyze != nil {
		bt.analyze(actx, pf, outs)
	}
	cancel()

	var changing []int
	var refs []string
	for _, i := range active {
		if outs[i].noopLine == "" {
			changing = append(changing, i)
			refs = append(refs, bt.actions[i].label)
		}
	}
	if len(changing) == 0 {
		return pf.result(reportLines(bt.actions, outs, nil, bt.dryRun)), nil, nil
	}
	if !bt.dryRun {
		msg := pf.message(bt.headline, refs, bt.options)
		if proceed, ask, err := s.confirm(req, msg, bt.payload, bt.confirm); !proceed {
			return ask, nil, err
		}
	}
	wrote := make(map[int]string, len(changing))
	failed := false
	if !bt.dryRun {
		for _, i := range changing {
			o, err := bt.actions[i].do(ctx, false)
			if err != nil {
				failed = true
				wrote[i] = "Error: " + err.Error()
				continue
			}
			wrote[i] = o.line
		}
	}
	res := pf.result(reportLines(bt.actions, outs, wrote, bt.dryRun))
	res.IsError = failed
	return res, nil, nil
}

// reportLines renders one line per action, in order: its lead lines, then
// its skip line, no-op line, dry-run line, or the line from the real write.
func reportLines(actions []action, outs []outcome, wrote map[int]string, dryRun bool) string {
	var out strings.Builder
	for i, a := range actions {
		for _, l := range a.lead {
			out.WriteString(strings.TrimSuffix(l, "\n") + "\n")
		}
		var line string
		switch {
		case a.skip != "":
			line = a.skip
		case dryRun:
			line = outs[i].line
		case outs[i].noopLine != "":
			line = outs[i].noopLine
		default:
			line = wrote[i]
		}
		out.WriteString(strings.TrimSuffix(line, "\n") + "\n")
	}
	return out.String()
}

// dryRunAll dry-runs every write that has something to write, collecting
// every rejection into one error so a bad object doesn't hide the others.
func dryRunAll(ctx context.Context, actions []action) ([]outcome, error) {
	outs := make([]outcome, len(actions))
	var rejected []string
	for i, a := range actions {
		if a.skip != "" {
			continue
		}
		o, err := a.do(ctx, true)
		if err != nil {
			rejected = append(rejected, err.Error())
			continue
		}
		outs[i] = o
	}
	if len(rejected) > 0 {
		return nil, fmt.Errorf("the server-side dry run was rejected, so nothing was changed:\n  %s", strings.Join(rejected, "\n  "))
	}
	return outs, nil
}

// access is one RBAC question: may the user do verb to the object q names?
type access struct {
	verb, sub string
	q         kube.Query
}

func (a access) attrs() map[string]any {
	attrs := map[string]any{"verb": a.verb, "group": a.q.Kind.GVK.Group, "version": a.q.Kind.GVK.Version, "resource": a.q.Kind.Resource}
	if a.sub != "" {
		attrs["subresource"] = a.sub
	}
	if a.q.Namespace != "" {
		attrs["namespace"] = a.q.Namespace
	}
	if a.q.Name != "" {
		attrs["name"] = a.q.Name
	}
	return attrs
}

func (a access) String() string {
	what := a.q.Kind.Resource
	if g := a.q.Kind.GVK.Group; g != "" {
		what += "." + g
	}
	if a.sub != "" {
		what += "/" + a.sub
	}
	if a.q.Name != "" {
		what += fmt.Sprintf(" %q", a.q.Name)
	}
	return a.verb + " " + what + kube.InNamespace(a.q.Namespace)
}

// preflight collects what a write will hit.
type preflight struct {
	s        *Tools
	b        *kube.Backend
	findings []impact.Finding
	notes    map[string]bool
	cache    map[string][]*unstructured.Unstructured
}

func (s *Tools) newPreflight(b *kube.Backend) *preflight {
	return &preflight{s: s, b: b, notes: map[string]bool{}, cache: map[string][]*unstructured.Unstructured{}}
}

func (pf *preflight) add(fs []impact.Finding) { pf.findings = append(pf.findings, fs...) }

func (pf *preflight) note(format string, args ...any) {
	pf.notes[fmt.Sprintf(format, args...)] = true
}

// checkAccess asks the API server whether each write is allowed, and fails
// on the first denial. A review that can't be made is a note: the dry run
// that follows is checked by RBAC too.
func (pf *preflight) checkAccess(ctx context.Context, checks []access) error {
	seen := map[string]bool{}
	for _, c := range checks {
		attrs := c.attrs()
		key := fmt.Sprint(attrs)
		if seen[key] {
			continue
		}
		if len(seen) == maxAnalyzed {
			pf.note("RBAC was checked for the first %d objects only; the API server enforces it for the rest", maxAnalyzed)
			return nil
		}
		seen[key] = true
		got, err := pf.s.read.AccessReview(ctx, pf.b, attrs)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			pf.note("RBAC could not be checked ahead of time; the API server enforces it")
			return nil
		}
		if !got.Allowed {
			reason := got.Reason
			if got.EvaluationError != "" {
				reason = strings.TrimSpace(reason + " evaluation error: " + got.EvaluationError)
			}
			if reason == "" {
				reason = "no RBAC rule allows it"
			}
			return fmt.Errorf("your kubeconfig user may not %s: %s (nothing was changed)", c, reason)
		}
	}
	return nil
}

// list lists the objects of a kind in a namespace for the analysis. A kind
// the cluster doesn't serve is skipped quietly; other failures become notes.
func (pf *preflight) list(ctx context.Context, group, kind, ns string) []*unstructured.Unstructured {
	return pf.listWith(ctx, group, kind, ns, metav1.ListOptions{})
}

func (pf *preflight) listWith(ctx context.Context, group, kind, ns string, opts metav1.ListOptions) []*unstructured.Unstructured {
	key := strings.Join([]string{group, kind, ns, opts.FieldSelector}, "|")
	if got, ok := pf.cache[key]; ok {
		return got
	}
	pf.cache[key] = nil
	k, ok := pf.b.Catalog.Snapshot().Preferred(group, kind)
	if !ok {
		return nil
	}
	items, more, err := kube.ListAll(ctx, kube.Query{Backend: pf.b, Kind: k, Namespace: ns}.Client(), opts, maxRelated)
	switch {
	case apierrors.IsNotFound(err):
		return nil
	case apierrors.IsForbidden(err):
		pf.note("%s could not be listed (forbidden), so what depends on them wasn't checked", k.Resource)
		return nil
	case err != nil:
		pf.note("%s could not be listed (%s), so what depends on them wasn't checked", k.Resource, failureWord(ctx, err))
		return nil
	}
	if more {
		pf.note("only the first %d %s were checked", maxRelated, k.Resource)
	}
	out := make([]*unstructured.Unstructured, len(items))
	for i := range items {
		out[i] = &items[i]
	}
	pf.cache[key] = out
	return out
}

func failureWord(ctx context.Context, err error) string {
	if ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) {
		return "out of time"
	}
	return "failed"
}

// get fetches one related object, or nil.
func (pf *preflight) get(ctx context.Context, k schema.GroupKind, ns, name string) *unstructured.Unstructured {
	kind, ok := pf.b.Catalog.Snapshot().Preferred(k.Group, k.Kind)
	if !ok || name == "" {
		return nil
	}
	obj, err := kube.Query{Backend: pf.b, Kind: kind, Namespace: ns, Name: name}.Get(ctx)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			pf.note("%s %s could not be read, so what depends on it wasn't checked", strings.ToLower(k.Kind), name)
		}
		return nil
	}
	return obj
}

// selectors lists the objects of ns whose selectors pick pods.
func (pf *preflight) selectors(ctx context.Context, ns string) impact.Selectors {
	return impact.Selectors{
		Services:        pf.list(ctx, "", "Service", ns),
		NetworkPolicies: pf.list(ctx, "networking.k8s.io", "NetworkPolicy", ns),
		PDBs:            pf.list(ctx, "policy", "PodDisruptionBudget", ns),
	}
}

// change analyzes one object's move from live to after (the dry run's
// result): the rollout it starts, the GitOps controllers that own it, the
// selectors it moves, and the replica count it sets.
func (pf *preflight) change(ctx context.Context, live, after *unstructured.Unstructured) {
	if after == nil {
		return
	}
	pf.add(impact.TemplateChange(live, after))
	if live == nil {
		return
	}
	pf.add(impact.GitOps(live))
	ns := after.GetNamespace()
	switch after.GetKind() {
	case "Pod":
		pf.podLabels(ctx, live, after)
	case "Service":
		if !reflect.DeepEqual(selectorOf(live), selectorOf(after)) {
			pf.add(impact.ServiceSelector(live, after, pf.list(ctx, "", "Pod", ns)))
		}
	default:
		old, cur := templateLabels(live), templateLabels(after)
		if cur != nil && !maps.Equal(old, cur) {
			pf.add(impact.LabelChange("pods of "+kindName(after), old, cur, pf.selectors(ctx, ns)))
		}
	}
	if cur, ok, _ := unstructured.NestedInt64(after.Object, "spec", "replicas"); ok && cur != replicasOf(live) {
		pf.scaling(ctx, live, cur)
	}
}

// podLabels reports the selectors a relabeled pod leaves or joins, and the
// controller that will replace it.
func (pf *preflight) podLabels(ctx context.Context, live, after *unstructured.Unstructured) {
	old, cur := live.GetLabels(), after.GetLabels()
	if maps.Equal(old, cur) {
		return
	}
	sel := pf.selectors(ctx, after.GetNamespace())
	for _, o := range after.GetOwnerReferences() {
		if o.Controller == nil || !*o.Controller {
			continue
		}
		gv, err := schema.ParseGroupVersion(o.APIVersion)
		if err != nil {
			break
		}
		if owner := pf.get(ctx, schema.GroupKind{Group: gv.Group, Kind: o.Kind}, after.GetNamespace(), o.Name); owner != nil {
			sel.Owners = []*unstructured.Unstructured{owner}
		}
		break
	}
	pf.add(impact.LabelChange("pod "+after.GetName(), old, cur, sel))
}

// scaling reports what changing workload's replicas to cur hits.
func (pf *preflight) scaling(ctx context.Context, workload *unstructured.Unstructured, cur int64) {
	ns := workload.GetNamespace()
	pf.add(impact.ScaleChange(workload, cur, pf.list(ctx, "policy", "PodDisruptionBudget", ns)))
	pf.add(impact.HPAOverride(workload, pf.list(ctx, "autoscaling", "HorizontalPodAutoscaler", ns)))
}

func selectorOf(svc *unstructured.Unstructured) map[string]string {
	m, _, _ := unstructured.NestedStringMap(svc.Object, "spec", "selector")
	return m
}

func templateLabels(u *unstructured.Unstructured) map[string]string {
	m, _, _ := unstructured.NestedStringMap(u.Object, "spec", "template", "metadata", "labels")
	return m
}

// replicasOf reads spec.replicas, which defaults to 1.
func replicasOf(u *unstructured.Unstructured) int64 {
	n, ok, _ := unstructured.NestedInt64(u.Object, "spec", "replicas")
	if !ok {
		return 1
	}
	return n
}

func kindName(u *unstructured.Unstructured) string { return u.GetKind() + " " + u.GetName() }

// message builds the confirmation. It is keyed by a hash of its text, so it
// has to read the same for the same call: the refs are sorted and capped,
// the findings sorted, and nothing in it is a pod name or an age.
func (pf *preflight) message(headline string, refs, options []string) string {
	var b strings.Builder
	b.WriteString(headline)
	refs = slices.Compact(slices.Sorted(slices.Values(refs)))
	for i, r := range refs {
		if i == maxRefs {
			fmt.Fprintf(&b, "\n  … and %d more", len(refs)-maxRefs)
			break
		}
		b.WriteString("\n  " + r)
	}
	for _, o := range options {
		b.WriteString("\n" + o)
	}
	b.WriteString("\n" + pf.impactBlock())
	return b.String()
}

// impactBlock lists the findings, most severe first, then the notes about
// what couldn't be checked.
func (pf *preflight) impactBlock() string {
	fs := impact.Sort(pf.findings)
	notes := slices.Sorted(maps.Keys(pf.notes))
	if len(fs) == 0 && len(notes) == 0 {
		return "Impact: nothing found that this change affects."
	}
	var b strings.Builder
	b.WriteString("Impact:")
	for _, f := range fs {
		b.WriteString("\n  " + f.String())
	}
	for _, n := range notes {
		b.WriteString("\n  note: " + n)
	}
	return b.String()
}

// result ends a tool's report with the impact block. If the report is too
// long to send whole, it is the report that is cut.
func (pf *preflight) result(report string) *mcp.CallToolResult {
	return tools.TextWithTrailer(report, "\n"+pf.impactBlock()+"\n", "narrow the selection")
}

// appendTo ends a finished result's text with the impact block.
func (pf *preflight) appendTo(res *mcp.CallToolResult) {
	for _, c := range res.Content {
		if t, ok := c.(*mcp.TextContent); ok {
			t.Text += "\n" + pf.impactBlock() + "\n"
			return
		}
	}
}

// objLabel names a queried object for a confirmation: TYPE/NAME in
// namespace NS.
func objLabel(q kube.Query) string {
	return kube.KindRef(q.Kind) + "/" + q.Name + kube.InNamespace(q.Namespace)
}
