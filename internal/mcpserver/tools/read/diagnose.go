package read

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/health"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/registry"
)

// Diagnose limits.
const (
	diagnoseBudget      = 15 * time.Second // for the whole call
	diagnoseMaxObjects  = 40               // objects below the subject that are fetched in full
	diagnoseMaxFindings = 8                // findings shown
	diagnoseMaxLogs     = 3                // findings that get a log excerpt
	diagnoseMaxWarnings = 5                // warning events listed beyond the findings
	diagnoseMaxRefs     = 20               // referenced ConfigMaps, Secrets and PVCs checked
	diagnoseMaxNodes    = 3                // nodes checked
	diagnoseLogBytes    = 8 << 10
	diagnoseDefaultLogs = 20
	diagnoseMaxLogLines = 100
	diagnoseLineRunes   = 160
)

const diagnoseDescription = "Find why an object is unhealthy, in one call: a ranked cause chain (root cause first) for a " +
	"workload, pod, job, PVC, node or custom resource, from its status, owners, children, referenced ConfigMaps/Secrets/PVCs " +
	"and warning events, with the previous log of crashing containers. resource is TYPE/NAME, e.g. `deploy/web`."

// DiagnoseInput is the diagnose tool's input.
type DiagnoseInput struct {
	Context   string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource  string `json:"resource" jsonschema:"TYPE/NAME of the object to diagnose, e.g. deploy/web"`
	Namespace string `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	LogLines  int64  `json:"logLines,omitempty" jsonschema:"log lines kept from a failing container (default 20, max 100)"`
}

// diagObj is an object under diagnosis and how far it is from the subject:
// negative for owners above it, positive for what it owns.
type diagObj struct {
	obj    *unstructured.Unstructured
	depth  int
	events eventResult
}

// diagnoseKinds are the built-in kinds below the subject that are fetched
// in full, along with the subject's custom kinds.
var diagnoseKinds = map[string]bool{
	"/Pod": true, "/PersistentVolumeClaim": true,
	"apps/Deployment": true, "apps/StatefulSet": true, "apps/DaemonSet": true,
	"batch/Job": true, "batch/CronJob": true, "/Service": true,
}

// checkServices runs trace's Service analysis, selector, endpoints and
// ports, on each Service, and turns its failed and doubtful hops into
// findings.
func (d *diagnosis) checkServices(ctx context.Context) {
	for _, o := range d.objs {
		if o.obj.GetKind() != "Service" || o.obj.GetAPIVersion() != "v1" {
			continue
		}
		v, err := d.s.analyzeService(ctx, d.b, o.obj, "", &d.notes)
		if err != nil {
			d.note("service %s not analyzed: %s", o.obj.GetName(), shortErr(err))
			continue
		}
		for _, h := range v.hops {
			sev := health.Warning
			switch h.mark {
			case markFail:
				sev = health.Blocker
			case markOK:
				continue
			}
			d.findings = append(d.findings, health.Finding{
				Severity: sev, Ref: "Service/" + o.obj.GetName(), Depth: o.depth,
				Summary: h.title + ": " + h.detail, Evidence: h.evidence,
			})
		}
	}
}

// Diagnose is the diagnose tool: a ranked chain of what is wrong with an
// object. The prompts call it too, with a nil request.
func (s *Tools) Diagnose(ctx context.Context, _ *mcp.CallToolRequest, in DiagnoseInput) (*mcp.CallToolResult, any, error) {
	ctx, cancel := context.WithTimeout(ctx, diagnoseBudget)
	defer cancel()
	b, targets, err := s.Clusters.ResolveTargets(ctx, in.Context, in.Resource)
	if err != nil {
		return nil, nil, err
	}
	if len(targets) != 1 || len(targets[0].Names) != 1 {
		return nil, nil, fmt.Errorf("%w: resource must be one TYPE/NAME, e.g. deploy/web", kube.ErrArgs)
	}
	k := targets[0].Kind
	subject, err := kube.Query{Backend: b, Kind: k, Namespace: kube.NamespaceFor(b, k, in.Namespace, false), Name: targets[0].Names[0]}.Get(ctx)
	if err != nil {
		return nil, nil, err
	}
	logLines := min(cmp.Or(in.LogLines, diagnoseDefaultLogs), diagnoseMaxLogLines)
	if logLines < 0 {
		logLines = diagnoseDefaultLogs
	}

	d := &diagnosis{s: s, b: b, now: s.Now(), logLines: logLines, subject: subject}
	d.gather(ctx, k)
	d.check(ctx)
	return tools.TextWithTrailer(d.render(), trailer(d.notes, d.tree.trailer()), "diagnose a narrower object"), nil, nil
}

// diagnosis is the state of one diagnose call.
type diagnosis struct {
	s        *Tools
	b        *kube.Backend
	now      time.Time
	logLines int64
	subject  *unstructured.Unstructured

	objs     []*diagObj // the subject, its owners, then what it owns
	notes    []string
	findings []health.Finding
	logs     map[*health.LogWant]string
	tree     *ownerTree
	warnings []unstructured.Unstructured
}

func (d *diagnosis) note(format string, a ...any) {
	n := fmt.Sprintf(format, a...)
	if !slices.Contains(d.notes, n) {
		d.notes = append(d.notes, n)
	}
}

// gather collects the subject's owners and children, and every object's
// events.
func (d *diagnosis) gather(ctx context.Context, k registry.Kind) {
	d.objs = []*diagObj{{obj: d.subject}}
	chain, notes := ownerChain(ctx, d.b, d.subject)
	for i, o := range chain {
		d.objs = append(d.objs, &diagObj{obj: o, depth: -(i + 1)})
	}
	for _, n := range notes {
		d.note("%s", n)
	}

	d.tree = newOwnerTree(d.b, d.now)
	d.tree.deadline = time.Now().Add(diagnoseBudget)
	nodes, _, _ := d.tree.walk(ctx, k, d.subject, 0)
	d.objs = append(d.objs, d.fetchChildren(ctx, nodes)...)
	d.fetchEvents(ctx)
}

// fetchChildren GETs the tree nodes worth checking: unhealthy-looking pods
// first, then the rest, up to diagnoseMaxObjects.
func (d *diagnosis) fetchChildren(ctx context.Context, nodes []treeNode) []*diagObj {
	var want []treeNode
	for _, n := range nodes {
		if diagnoseKinds[groupKind(n.kind)] || n.kind.Source == registry.SourceCRD {
			want = append(want, n)
		}
	}
	// Pods that are not plainly Running, then other kinds, then running pods.
	priority := func(n treeNode) int {
		switch n.status {
		case "":
			return 1
		case "Running":
			return 2
		}
		return 0
	}
	slices.SortStableFunc(want, func(a, b treeNode) int { return cmp.Compare(priority(a), priority(b)) })
	if len(want) > diagnoseMaxObjects {
		d.note("%d of %d child objects were not checked; the least suspicious pods were skipped", len(want)-diagnoseMaxObjects, len(want))
		want = want[:diagnoseMaxObjects]
	}
	got := make([]*diagObj, len(want))
	errs := make([]error, len(want))
	parallel(len(want), func(i int) {
		n := want[i]
		obj, err := kube.Query{Backend: d.b, Kind: n.kind, Namespace: n.ns, Name: n.name}.Get(ctx)
		if err != nil {
			errs[i] = err
			return
		}
		got[i] = &diagObj{obj: obj, depth: n.depth}
	})
	var out []*diagObj
	for i, o := range got {
		if o == nil {
			d.note("%s/%s not read: %s", want[i].kind.GVK.Kind, want[i].name, shortErr(errs[i]))
			continue
		}
		out = append(out, o)
	}
	return out
}

// parallel runs f for each index below n, at most treeParallel at a time.
func parallel(n int, f func(i int)) {
	sem := make(chan struct{}, treeParallel)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			f(i)
		})
	}
	wg.Wait()
}

func (d *diagnosis) fetchEvents(ctx context.Context) {
	list := make([]*unstructured.Unstructured, len(d.objs))
	for i, o := range d.objs {
		list[i] = o.obj
	}
	results := fetchEvents(ctx, d.b, list)
	for i, r := range results {
		d.objs[i].events = r
		if r.err != nil {
			d.note("events of %s/%s not read: %s", list[i].GetKind(), list[i].GetName(), shortErr(r.err))
		}
		for _, e := range r.items {
			if typ, _, _ := unstructured.NestedString(e.Object, "type"); typ == "Warning" {
				d.warnings = append(d.warnings, e)
			}
		}
	}
}

// check runs the health checks, then the follow-up reads they call for.
func (d *diagnosis) check(ctx context.Context) {
	for _, o := range d.objs {
		for _, f := range health.Check(o.obj, o.events.items, d.now) {
			f.Depth = o.depth
			d.findings = append(d.findings, f)
		}
	}
	d.checkServices(ctx)
	d.checkReferences(ctx)
	d.checkNodes(ctx)
	health.Rank(d.findings)
	d.readLogs(ctx)
}

// podRef is a ConfigMap, Secret, PVC or ServiceAccount a pod names.
type podRef struct {
	kind, name string
	pod        *diagObj // the first pod naming it
}

func (r podRef) label() string { return r.kind + " " + r.name }

// checkReferences looks for referenced objects that don't exist, for pods
// that haven't started. It reads metadata Tables only, so Secret data is
// never fetched.
func (d *diagnosis) checkReferences(ctx context.Context) {
	seen := map[podRef]bool{}
	var refs []podRef
	for _, o := range d.objs {
		if o.obj.GetKind() != "Pod" || !startingUp(o.obj) {
			continue
		}
		for _, r := range podReferences(o.obj) {
			r.pod = nil
			if seen[r] {
				continue
			}
			seen[r] = true
			r.pod = o
			refs = append(refs, r)
		}
	}
	if len(refs) > diagnoseMaxRefs {
		d.note("%d referenced objects were not checked for existence", len(refs)-diagnoseMaxRefs)
		refs = refs[:diagnoseMaxRefs]
	}
	snap := d.b.Catalog.Snapshot()
	missing := make([]bool, len(refs))
	errs := make([]error, len(refs))
	parallel(len(refs), func(i int) {
		r := refs[i]
		kind, ok := snap.Preferred("", r.kind)
		if !ok || !kind.Supports("list") {
			return
		}
		tbl, err := kube.Query{Backend: d.b, Kind: kind, Namespace: r.pod.obj.GetNamespace(), FieldSelector: "metadata.name=" + r.name, Limit: 1}.Table(ctx, d.now)
		if err != nil {
			errs[i] = err
			return
		}
		missing[i] = len(tbl.Rows) == 0
	})
	for i, r := range refs {
		switch {
		case errs[i] != nil:
			d.note("could not check that %s exists: %s", r.label(), shortErr(errs[i]))
		case missing[i]:
			// One level deeper than the pod, since a missing object is why
			// the pod can't start.
			d.findings = append(d.findings, health.Finding{
				Severity: health.Blocker,
				Ref:      r.pod.obj.GetKind() + "/" + r.pod.obj.GetName(),
				Depth:    r.pod.depth + 1,
				Summary:  fmt.Sprintf("%s doesn't exist in namespace %s, but the pod uses it", r.label(), r.pod.obj.GetNamespace()),
			})
		}
	}
}

// startingUp reports whether a pod is Pending or has a container stuck
// before it ran, which is when missing references matter.
func startingUp(pod *unstructured.Unstructured) bool {
	if phase, _, _ := unstructured.NestedString(pod.Object, "status", "phase"); phase == "Pending" {
		return true
	}
	statuses, _, _ := unstructured.NestedSlice(pod.Object, "status", "containerStatuses")
	for _, raw := range statuses {
		cs, _ := raw.(map[string]any)
		st, _ := cs["state"].(map[string]any)
		w, _ := st["waiting"].(map[string]any)
		if r, _ := w["reason"].(string); r == "ContainerCreating" || r == "CreateContainerConfigError" {
			return true
		}
	}
	return false
}

// refSpec says where a reference to an object of a kind sits in a map.
type refSpec struct{ key, nameKey, kind string }

var (
	volumeRefs  = []refSpec{{"configMap", "name", "ConfigMap"}, {"secret", "secretName", "Secret"}, {"persistentVolumeClaim", "claimName", "PersistentVolumeClaim"}}
	envFromRefs = []refSpec{{"configMapRef", "name", "ConfigMap"}, {"secretRef", "name", "Secret"}}
	envRefs     = []refSpec{{"configMapKeyRef", "name", "ConfigMap"}, {"secretKeyRef", "name", "Secret"}}
)

// namedRefs returns the non-optional references m holds, per specs.
func namedRefs(m map[string]any, specs []refSpec) []podRef {
	var out []podRef
	for _, sp := range specs {
		r, ok := m[sp.key].(map[string]any)
		if !ok {
			continue
		}
		name, _ := r[sp.nameKey].(string)
		if optional, _ := r["optional"].(bool); optional || name == "" {
			continue
		}
		out = append(out, podRef{kind: sp.kind, name: name})
	}
	return out
}

// mapList returns the map elements of a list value.
func mapList(v any) []map[string]any {
	list, _ := v.([]any)
	out := make([]map[string]any, 0, len(list))
	for _, e := range list {
		if m, ok := e.(map[string]any); ok {
			out = append(out, m)
		}
	}
	return out
}

// podReferences lists the non-optional objects a pod's volumes and
// containers name, and its ServiceAccount.
func podReferences(pod *unstructured.Unstructured) []podRef {
	var refs []podRef
	spec, _ := pod.Object["spec"].(map[string]any)
	for _, v := range mapList(spec["volumes"]) {
		refs = append(refs, namedRefs(v, volumeRefs)...)
		if proj, ok := v["projected"].(map[string]any); ok {
			for _, src := range mapList(proj["sources"]) {
				refs = append(refs, namedRefs(src, volumeRefs)...)
			}
		}
	}
	for _, key := range []string{"containers", "initContainers"} {
		for _, c := range mapList(spec[key]) {
			for _, e := range mapList(c["envFrom"]) {
				refs = append(refs, namedRefs(e, envFromRefs)...)
			}
			for _, e := range mapList(c["env"]) {
				from, _ := e["valueFrom"].(map[string]any)
				refs = append(refs, namedRefs(from, envRefs)...)
			}
		}
	}
	if sa, _ := spec["serviceAccountName"].(string); sa != "" && sa != "default" {
		refs = append(refs, podRef{kind: "ServiceAccount", name: sa})
	}
	return refs
}

// checkNodes checks the nodes of pods that have problems: a NotReady node
// is why its pods are unhealthy.
func (d *diagnosis) checkNodes(ctx context.Context) {
	var names []string
	depth := map[string]int{}
	for _, f := range d.findings {
		for _, o := range d.objs {
			if o.obj.GetKind()+"/"+o.obj.GetName() != f.Ref || o.obj.GetKind() != "Pod" {
				continue
			}
			if n, _, _ := unstructured.NestedString(o.obj.Object, "spec", "nodeName"); n != "" {
				if !slices.Contains(names, n) {
					names = append(names, n)
				}
				depth[n] = max(depth[n], o.depth+1)
			}
		}
	}
	slices.Sort(names)
	if len(names) > diagnoseMaxNodes {
		d.note("%d nodes of failing pods were not checked", len(names)-diagnoseMaxNodes)
		names = names[:diagnoseMaxNodes]
	}
	kind, ok := d.b.Catalog.Snapshot().Preferred("", "Node")
	if !ok {
		return
	}
	for _, name := range names {
		node, err := kube.Query{Backend: d.b, Kind: kind, Name: name}.Get(ctx)
		if err != nil {
			d.note("node %s not read: %s", name, shortErr(err))
			continue
		}
		for _, f := range health.Check(node, nil, d.now) {
			f.Depth = depth[name]
			d.findings = append(d.findings, f)
		}
	}
}

// readLogs reads the log excerpt the top findings ask for.
func (d *diagnosis) readLogs(ctx context.Context) {
	var wants []*health.LogWant
	pods := map[*health.LogWant]string{}
	for _, f := range d.findings[:min(len(d.findings), diagnoseMaxFindings)] {
		if f.Logs == nil || len(wants) >= diagnoseMaxLogs {
			continue
		}
		for _, o := range d.objs {
			if o.obj.GetKind() == "Pod" && o.obj.GetName() == f.Logs.Pod {
				wants = append(wants, f.Logs)
				pods[f.Logs] = o.obj.GetNamespace()
			}
		}
	}
	got := make([]string, len(wants))
	parallel(len(wants), func(i int) {
		w := wants[i]
		body, _, err := d.s.fetchLog(ctx, d.b, pods[w], kube.LogStream{Pod: w.Pod, Container: w.Container},
			LogsInput{Tail: d.logLines, Previous: w.Previous}, 0, diagnoseLogBytes)
		if err != nil {
			got[i] = "log unavailable: " + oneLine(shortErr(err), diagnoseLineRunes)
			return
		}
		got[i] = string(body)
	})
	d.logs = map[*health.LogWant]string{}
	for i, w := range wants {
		d.logs[w] = got[i]
	}
}

// render writes the diagnosis.
func (d *diagnosis) render() string {
	subject := d.subject.GetKind() + "/" + d.subject.GetName()
	checked := d.checkedLine()
	if len(d.findings) == 0 {
		line := "No problems found: " + subject
		if st := health.Status(d.subject); st != "" {
			line += " " + st
		}
		return line + ". " + checked + "\n"
	}
	var out strings.Builder
	fmt.Fprintf(&out, "Diagnosis of %s: %d %s, root cause first\n", subject, len(d.findings), plural(len(d.findings), "problem", "problems"))
	shown := d.findings[:min(len(d.findings), diagnoseMaxFindings)]
	for i, f := range shown {
		fmt.Fprintf(&out, "%d. [%s] %s: %s\n", i+1, f.Severity, f.Ref, f.Summary)
		for _, e := range f.Evidence {
			out.WriteString("   - " + e + "\n")
		}
		if f.Logs != nil {
			d.renderLog(&out, f.Logs)
		}
	}
	if more := len(d.findings) - len(shown); more > 0 {
		fmt.Fprintf(&out, "… %d more %s not shown\n", more, plural(more, "problem", "problems"))
	}
	d.renderWarnings(&out, shown)
	out.WriteString(checked + "\n")
	return out.String()
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

// renderLog writes a finding's log excerpt, if one was read. Every line
// carries a prefix, so log text can't pass for output structure.
func (d *diagnosis) renderLog(out *strings.Builder, w *health.LogWant) {
	body, ok := d.logs[w]
	if !ok {
		return
	}
	label := "log"
	if w.Previous {
		label = "previous log"
	}
	if strings.HasPrefix(body, "log unavailable") {
		out.WriteString("   " + label + " of " + w.Container + ": " + body[len("log "):] + "\n")
		return
	}
	lines := strings.Split(strings.TrimRight(body, "\n"), "\n")
	if len(lines) == 1 && lines[0] == "" {
		out.WriteString("   " + label + " of " + w.Container + " is empty\n")
		return
	}
	fmt.Fprintf(out, "   %s of %s (last %d lines):\n", label, w.Container, len(lines))
	for _, l := range lines {
		out.WriteString("   | " + oneLine(l, diagnoseLineRunes) + "\n")
	}
}

// renderWarnings lists recent warning events that no finding already shows.
func (d *diagnosis) renderWarnings(out *strings.Builder, shown []health.Finding) {
	type key struct{ ref, reason, msg string }
	counts := map[key]int{}
	latest := map[key]time.Time{}
	for _, e := range d.warnings {
		reason, _, _ := unstructured.NestedString(e.Object, "reason")
		msg, _, _ := unstructured.NestedString(e.Object, "message")
		kind, _, _ := unstructured.NestedString(e.Object, "involvedObject", "kind")
		name, _, _ := unstructured.NestedString(e.Object, "involvedObject", "name")
		msg = oneLine(msg, diagnoseLineRunes)
		if slices.ContainsFunc(shown, func(f health.Finding) bool {
			return strings.Contains(f.Summary, reason+":") || strings.Contains(f.Summary, msg) || slices.ContainsFunc(f.Evidence, func(e string) bool { return strings.Contains(e, msg) })
		}) {
			continue
		}
		k := key{kind + "/" + name, reason, msg}
		counts[k] += int(max(eventCount(e), 1))
		if t := eventTime(e); t.After(latest[k]) {
			latest[k] = t
		}
	}
	keys := make([]key, 0, len(counts))
	for k := range counts {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b key) int {
		return cmp.Or(latest[b].Compare(latest[a]), cmp.Compare(a.ref+a.reason, b.ref+b.reason))
	})
	if len(keys) == 0 {
		return
	}
	out.WriteString("Recent warnings:\n")
	for _, k := range keys[:min(len(keys), diagnoseMaxWarnings)] {
		fmt.Fprintf(out, "  %s %s: %s (%s ago, x%d)\n", k.ref, k.reason, k.msg, kube.Age(latest[k], d.now), counts[k])
	}
}

// checkedLine says what was examined, by kind.
func (d *diagnosis) checkedLine() string {
	counts := map[string]int{}
	for _, o := range d.objs {
		counts[o.obj.GetKind()]++
	}
	kinds := make([]string, 0, len(counts))
	for k := range counts {
		kinds = append(kinds, k)
	}
	slices.Sort(kinds)
	parts := make([]string, 0, len(kinds))
	for _, k := range kinds {
		parts = append(parts, fmt.Sprintf("%d %s", counts[k], k))
	}
	return fmt.Sprintf("Checked: %s; %d warning %s.", strings.Join(parts, ", "), len(d.warnings), plural(len(d.warnings), "event", "events"))
}

// oneLine makes cluster-supplied text safe for one line of output: control
// characters become spaces, runs of space collapse, and long text is cut.
func oneLine(s string, maxRunes int) string {
	s = strings.Join(strings.Fields(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)), " ")
	if r := []rune(s); len(r) > maxRunes {
		return string(r[:maxRunes]) + "…"
	}
	return s
}
