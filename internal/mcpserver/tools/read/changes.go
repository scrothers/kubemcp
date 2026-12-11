package read

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/output"
	"github.com/scrothers/kubemcp/internal/registry"
	"github.com/scrothers/kubemcp/internal/resolve"
	"github.com/scrothers/kubemcp/internal/textdiff"
	"github.com/scrothers/kubemcp/internal/timeline"
)

const changesDescription = "What changed recently, newest last: a timeline for a namespace, or for one object (resource) with its pods, " +
	"rollout revisions, HPA, PDBs, Services and mounted ConfigMaps/Secrets. Sources: who changed which fields (managedFields), " +
	"creations and deletions, template diffs between revisions, Warning and state-change events, container restarts. " +
	"ConfigMap and Secret changes name keys only, never values. Use after diagnose to find the change behind a failure."

// Limits of one changes call.
const (
	defaultChangesSince = time.Hour
	maxChangesSince     = 7 * 24 * time.Hour
	defaultChangesLimit = 100
	maxChangesLimit     = 500
	changesParallel     = 8
	changesBudget       = 10 * time.Second
	changesPage         = 500  // rows read per kind
	changesMaxEvents    = 2000 // events read in a namespace
	changesMaxPods      = 30   // pods followed for one object
	changesMaxMounted   = 20   // ConfigMaps and Secrets followed for one object
	changesMaxRevisions = 5    // workloads whose revisions a namespace scan diffs
	changesDiffLines    = 40   // lines of one template diff
	changesHint         = "lower limit, or narrow with namespace, kinds or since"
	revisionHistoryAnno = "deployment.kubernetes.io/revision-history"
)

// defaultChangeKinds are the kinds a namespace scan lists, as group/Kind.
// Events and leases are left out: they churn without being changes.
var defaultChangeKinds = []string{
	"apps/Deployment", "apps/StatefulSet", "apps/DaemonSet", "batch/CronJob", "batch/Job",
	"/Service", "networking.k8s.io/Ingress", "/ConfigMap", "/Secret",
	"autoscaling/HorizontalPodAutoscaler", "policy/PodDisruptionBudget", "networking.k8s.io/NetworkPolicy",
	"/PersistentVolumeClaim", "rbac.authorization.k8s.io/Role", "rbac.authorization.k8s.io/RoleBinding",
}

// ChangesInput is the changes tool's input.
type ChangesInput struct {
	Context       string   `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Namespace     string   `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	Resource      string   `json:"resource,omitempty" jsonschema:"TYPE/NAME to follow one object and what it depends on, e.g. deploy/web; omit to scan the namespace"`
	Since         string   `json:"since,omitempty" jsonschema:"look-back window, e.g. 30m, 6h, 2d (default 1h, max 7d)"`
	Kinds         []string `json:"kinds,omitempty" jsonschema:"namespace scan: kinds to read instead of the defaults (workloads, Services, ConfigMaps, Secrets, HPAs, ...)"`
	Limit         int      `json:"limit,omitempty" jsonschema:"newest entries to show (default 100, max 500)"`
	IncludeStatus bool     `json:"includeStatus,omitempty" jsonschema:"also show status-only field updates"`
}

// Changes is the changes tool: a timeline of what changed in a namespace
// or around one object. It ignores the request, so callers may pass nil.
func (s *Tools) Changes(ctx context.Context, _ *mcp.CallToolRequest, in ChangesInput) (*mcp.CallToolResult, any, error) {
	body, notes, err := s.changes(ctx, in)
	if err != nil {
		return nil, nil, err
	}
	return tools.TextWithTrailer(body, trailer(notes), changesHint), nil, nil
}

// ChangesReport renders a namespace's changes over a window, as the
// changes tool does, for the changes resource. An empty namespace means the
// context's default and an empty since means the default window.
func (s *Tools) ChangesReport(ctx context.Context, contextName, namespace, since string) (string, error) {
	body, notes, err := s.changes(ctx, ChangesInput{Context: contextName, Namespace: namespace, Since: since})
	if err != nil {
		return "", err
	}
	return kube.Cut(body, trailer(notes), changesHint), nil
}

// parseSince reads the look-back window: a Go duration, or days as Nd.
func parseSince(s string) (time.Duration, error) {
	if s == "" {
		return defaultChangesSince, nil
	}
	var d time.Duration
	if days, ok := strings.CutSuffix(s, "d"); ok {
		n, err := strconv.ParseFloat(days, 64)
		if err != nil {
			return 0, fmt.Errorf("%w: since %q is not a duration like 30m, 6h or 2d", kube.ErrArgs, s)
		}
		d = time.Duration(n * float64(24*time.Hour))
	} else {
		var err error
		if d, err = time.ParseDuration(s); err != nil {
			return 0, fmt.Errorf("%w: since %q is not a duration like 30m, 6h or 2d", kube.ErrArgs, s)
		}
	}
	if d <= 0 || d > maxChangesSince {
		return 0, fmt.Errorf("%w: since must be above 0 and at most 7d", kube.ErrArgs)
	}
	return d, nil
}

// windowText phrases a window the way it is asked for: 90m, 6h, 2d.
func windowText(d time.Duration) string {
	if d%(24*time.Hour) == 0 {
		return strconv.Itoa(int(d/(24*time.Hour))) + "d"
	}
	s := d.Round(time.Second).String()
	if t, ok := strings.CutSuffix(s, "m0s"); ok {
		s = t + "m"
	}
	if t, ok := strings.CutSuffix(s, "h0m"); ok {
		s = t + "h"
	}
	return s
}

// changeRun is the state of one changes call.
type changeRun struct {
	s   *Tools
	b   *kube.Backend
	ns  string
	now time.Time
	opt timeline.Options

	mu      sync.Mutex
	entries []timeline.Entry
	notes   []string
}

func (r *changeRun) add(es ...timeline.Entry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries = append(r.entries, es...)
}

func (r *changeRun) note(n string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !slices.Contains(r.notes, n) {
		r.notes = append(r.notes, n)
	}
}

// fail records why a read failed. A kind the server doesn't serve is
// skipped silently; a forbidden one is noted.
func (r *changeRun) fail(what string, err error) {
	switch {
	case apierrors.IsNotFound(err):
	case apierrors.IsForbidden(err):
		r.note("no access to " + what + " (forbidden)")
	default:
		r.note(what + " not read: " + shortErr(err))
	}
}

// parallel runs tasks a few at a time and waits for them.
func (r *changeRun) parallel(tasks []func()) {
	sem := make(chan struct{}, changesParallel)
	var wg sync.WaitGroup
	for _, task := range tasks {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			task()
		})
	}
	wg.Wait()
}

// changes builds the report and the notes that follow it.
func (s *Tools) changes(ctx context.Context, in ChangesInput) (string, []string, error) {
	if in.Limit < 0 || in.Limit > maxChangesLimit {
		return "", nil, fmt.Errorf("%w: limit must be between 1 and %d", kube.ErrArgs, maxChangesLimit)
	}
	since, err := parseSince(in.Since)
	if err != nil {
		return "", nil, err
	}
	b, err := s.Clusters.Backend(ctx, in.Context)
	if err != nil {
		return "", nil, err
	}
	now := s.Now()
	r := &changeRun{s: s, b: b, ns: cmp.Or(in.Namespace, b.Namespace), now: now,
		opt: timeline.Options{Since: now.Add(-since), IncludeStatus: in.IncludeStatus}}
	ctx, cancel := context.WithTimeout(ctx, changesBudget)
	defer cancel()

	scope := "namespace " + r.ns
	if in.Resource != "" {
		if scope, err = r.object(ctx, in.Resource, in.Namespace); err != nil {
			return "", nil, err
		}
	} else {
		r.namespace(ctx, in.Kinds)
	}

	rep := timeline.Render(timeline.Merge(r.entries), now, cmp.Or(in.Limit, defaultChangesLimit))
	window := windowText(since)
	notes := r.notes
	slices.Sort(notes)
	if rep.Total == 0 {
		return fmt.Sprintf("No changes found in %s in the last %s.\n", scope, window), notes, nil
	}
	head := fmt.Sprintf("Changes in %s, last %s (%d entries, oldest first):\n", scope, window, rep.Shown)
	if rep.Total > rep.Shown {
		head = fmt.Sprintf("Changes in %s, last %s (newest %d of %d entries, oldest first):\n", scope, window, rep.Shown, rep.Total)
		notes = append(notes, "Older entries were left out; raise limit or shorten since.")
	}
	body := head + rep.Table
	if rep.Details != "" {
		body += "\n" + rep.Details
	}
	return body, notes, nil
}

// namespace reads the default kinds, or the requested ones, along with the
// namespace's events and pod restarts.
func (r *changeRun) namespace(ctx context.Context, requested []string) {
	snap := r.b.Catalog.Snapshot()
	var kinds []registry.Kind
	if len(requested) == 0 {
		for _, key := range defaultChangeKinds {
			group, kind, _ := strings.Cut(key, "/")
			if k, ok := snap.Preferred(group, kind); ok && k.Namespaced && k.Supports("list") {
				kinds = append(kinds, k)
			}
		}
	}
	for _, name := range requested {
		k, err := resolve.Kind(snap, name)
		switch {
		case err != nil:
			r.note(fmt.Sprintf("kind %q skipped: %s", name, shortErr(err)))
		case !k.Namespaced || !k.Supports("list"):
			r.note(fmt.Sprintf("kind %q skipped: not a listable namespaced kind", name))
		default:
			kinds = append(kinds, k)
		}
	}
	var (
		wmu       sync.Mutex
		workloads []workloadRef
	)
	tasks := make([]func(), 0, len(kinds)+2)
	tasks = append(tasks, func() { r.restarts(ctx) }, func() { r.nsEvents(ctx) })
	for _, k := range kinds {
		tasks = append(tasks, func() {
			if changed := r.scan(ctx, k); len(changed) > 0 && hasRevisions(k) {
				wmu.Lock()
				defer wmu.Unlock()
				workloads = append(workloads, changed...)
			}
		})
	}
	r.parallel(tasks)

	// Rollouts show in a workload's own fields first, so only workloads that
	// changed are worth the extra reads for their revisions.
	slices.SortFunc(workloads, func(a, b workloadRef) int { return cmp.Compare(a.name, b.name) })
	if len(workloads) > changesMaxRevisions {
		r.note(fmt.Sprintf("Revision diffs were read for %d of %d changed workloads.", changesMaxRevisions, len(workloads)))
		workloads = workloads[:changesMaxRevisions]
	}
	rev := make([]func(), 0, len(workloads))
	for _, w := range workloads {
		rev = append(rev, func() {
			q := kube.Query{Backend: r.b, Kind: w.kind, Namespace: r.ns, Name: w.name}
			obj, err := q.Client().Get(ctx, w.name, metav1.GetOptions{})
			if err != nil {
				r.fail(w.kind.Resource+"/"+w.name, err)
				return
			}
			r.revisions(ctx, q, obj)
		})
	}
	r.parallel(rev)
}

// workloadRef is a workload whose revisions may hold a rollout.
type workloadRef struct {
	kind registry.Kind
	name string
}

func hasRevisions(k registry.Kind) bool {
	return k.GVK.Group == "apps" && slices.Contains([]string{"Deployment", "StatefulSet", "DaemonSet"}, k.GVK.Kind)
}

// scan lists one kind's metadata and turns it into entries, returning the
// objects that changed. A Table carries each object's metadata with its
// managedFields, and never a Secret's data.
func (r *changeRun) scan(ctx context.Context, k registry.Kind) []workloadRef {
	q := kube.Query{Backend: r.b, Kind: k, Namespace: r.ns, Limit: changesPage}
	tbl, err := q.Table(ctx, r.now)
	if err != nil {
		r.fail(k.Resource, err)
		return nil
	}
	if tbl.Continue != "" {
		r.note(fmt.Sprintf("Only the first %d %s were read; narrow with kinds.", changesPage, k.Resource))
	}
	var changed []workloadRef
	for _, row := range tbl.Rows {
		meta, ok := rowMeta(row)
		if !ok {
			r.note(fmt.Sprintf("Some %s rows were unreadable and skipped.", k.Resource))
			continue
		}
		es := timeline.ObjectEntries(k.GVK.Kind, objectRef(k, meta.Name), &meta, r.opt)
		r.add(es...)
		if len(es) > 0 {
			changed = append(changed, workloadRef{k, meta.Name})
		}
	}
	return changed
}

// rowMeta reads the metadata a Table row carries.
func rowMeta(row metav1.TableRow) (metav1.ObjectMeta, bool) {
	var obj struct {
		Metadata metav1.ObjectMeta `json:"metadata"`
	}
	if json.Unmarshal(row.Object.Raw, &obj) != nil || obj.Metadata.Name == "" {
		return metav1.ObjectMeta{}, false
	}
	return obj.Metadata, true
}

func objectRef(k registry.Kind, name string) string { return strings.ToLower(k.GVK.Kind) + "/" + name }

// nsEvents adds the notable events of the namespace.
func (r *changeRun) nsEvents(ctx context.Context) {
	items, capped, err := kube.ListAll(ctx, r.b.Dynamic.Resource(eventsGVR).Namespace(r.ns), metav1.ListOptions{}, changesMaxEvents)
	if err != nil {
		r.fail("events", err)
		return
	}
	if capped {
		r.note(fmt.Sprintf("Only the first %d events were read; newer ones may be missing.", changesMaxEvents))
	}
	r.add(eventEntries(items, r.opt)...)
}

// restarts adds container restarts from the namespace's pods.
func (r *changeRun) restarts(ctx context.Context) {
	pods, err := kube.ServedPods(r.b)
	if err != nil {
		return
	}
	items, capped, err := kube.ListAll(ctx, kube.Query{Backend: r.b, Kind: pods, Namespace: r.ns}.Client(), metav1.ListOptions{}, changesPage)
	if err != nil {
		r.fail("pods", err)
		return
	}
	if capped {
		r.note(fmt.Sprintf("Only the first %d pods were checked for restarts.", changesPage))
	}
	for i := range items {
		r.add(restartEntries(&items[i], r.opt)...)
	}
}

// object follows one object and what it depends on. It returns the scope's
// name for the report.
func (r *changeRun) object(ctx context.Context, resource, namespace string) (string, error) {
	_, targets, err := r.s.Clusters.NamedTargets(ctx, r.b.Name, resource, "changes")
	if err != nil {
		return "", err
	}
	if len(targets) != 1 || len(targets[0].Names) != 1 {
		return "", fmt.Errorf("%w: resource must name one object, such as deploy/web", kube.ErrArgs)
	}
	k := targets[0].Kind
	q := kube.Query{Backend: r.b, Kind: k, Namespace: kube.NamespaceFor(r.b, k, namespace, false), Name: targets[0].Names[0]}
	r.ns = q.Namespace
	ref := kube.KindRef(k) + "/" + q.Name
	if k.GVK.Group == "" && k.GVK.Kind == "Secret" {
		// Never GET a Secret: its metadata comes from a Table.
		meta, err := r.meta(ctx, q)
		if err != nil {
			return "", err
		}
		r.add(timeline.ObjectEntries(k.GVK.Kind, objectRef(k, q.Name), &meta, r.opt)...)
		return ref, nil
	}
	obj, err := q.Get(ctx)
	if err != nil {
		return "", err
	}
	r.add(timeline.ObjectEntries(k.GVK.Kind, objectRef(k, q.Name), obj, r.opt)...)

	pods := r.pods(ctx, obj)
	watched := append([]*unstructured.Unstructured{obj}, pods...)
	tasks := []func(){
		func() { r.eventsFor(ctx, watched) },
		func() { r.related(ctx, obj) },
		func() { r.mounted(ctx, obj) },
	}
	if hasRevisions(k) {
		tasks = append(tasks, func() { r.revisions(ctx, q, obj) })
	}
	r.parallel(tasks)
	return ref, nil
}

// meta reads one object's metadata through a Table.
func (r *changeRun) meta(ctx context.Context, q kube.Query) (metav1.ObjectMeta, error) {
	tbl, err := q.Table(ctx, r.now)
	if err != nil {
		return metav1.ObjectMeta{}, err
	}
	if len(tbl.Rows) == 1 {
		if meta, ok := rowMeta(tbl.Rows[0]); ok {
			return meta, nil
		}
	}
	return metav1.ObjectMeta{}, fmt.Errorf("%s %q: no readable metadata", q.Kind.Resource, q.Name)
}

// pods returns the pods an object runs, or the pod itself, and adds their
// lifecycle and restart entries.
func (r *changeRun) pods(ctx context.Context, obj *unstructured.Unstructured) []*unstructured.Unstructured {
	var items []unstructured.Unstructured
	switch {
	case obj.GetKind() == "Pod" && obj.GetAPIVersion() == "v1":
		items = []unstructured.Unstructured{*obj}
	default:
		sel, err := kube.WorkloadSelector(obj)
		pk, perr := kube.ServedPods(r.b)
		if err != nil || perr != nil {
			return nil
		}
		if items, err = kube.ListPods(ctx, r.b, pk, obj.GetNamespace(), sel); err != nil {
			r.fail("pods", err)
			return nil
		}
	}
	if len(items) > changesMaxPods {
		r.note(fmt.Sprintf("Followed %d of %d pods.", changesMaxPods, len(items)))
		items = items[:changesMaxPods]
	}
	out := make([]*unstructured.Unstructured, len(items))
	for i := range items {
		p := &items[i]
		out[i] = p
		r.add(timeline.Lifecycle("pod/"+p.GetName(), p, r.opt)...)
		r.add(restartEntries(p, r.opt)...)
	}
	return out
}

// eventsFor adds the notable events of each object.
func (r *changeRun) eventsFor(ctx context.Context, objs []*unstructured.Unstructured) {
	for _, res := range fetchEvents(ctx, r.b, objs) {
		if res.err != nil {
			r.fail("events", res.err)
			continue
		}
		r.add(eventEntries(res.items, r.opt)...)
	}
}

// related adds the changes of the HPA, PDBs and Services that point at an
// object or its pods.
func (r *changeRun) related(ctx context.Context, obj *unstructured.Unstructured) {
	podLabels := podTemplateLabels(obj)
	for _, key := range []string{"autoscaling/HorizontalPodAutoscaler", "policy/PodDisruptionBudget", "/Service"} {
		group, kind, _ := strings.Cut(key, "/")
		k, ok := r.b.Catalog.Snapshot().Preferred(group, kind)
		if !ok || !k.Supports("list") {
			continue
		}
		items, _, err := kube.ListAll(ctx, kube.Query{Backend: r.b, Kind: k, Namespace: obj.GetNamespace()}.Client(), metav1.ListOptions{}, changesPage)
		if err != nil {
			r.fail(k.Resource, err)
			continue
		}
		for i := range items {
			if relates(kind, &items[i], obj, podLabels) {
				r.add(timeline.ObjectEntries(kind, objectRef(k, items[i].GetName()), &items[i], r.opt)...)
			}
		}
	}
}

// relates reports whether an HPA targets obj, or a PDB or Service
// selects its pods.
func relates(kind string, item, obj *unstructured.Unstructured, podLabels map[string]string) bool {
	switch kind {
	case "HorizontalPodAutoscaler":
		tk, _, _ := unstructured.NestedString(item.Object, "spec", "scaleTargetRef", "kind")
		tn, _, _ := unstructured.NestedString(item.Object, "spec", "scaleTargetRef", "name")
		return tk == obj.GetKind() && tn == obj.GetName()
	case "PodDisruptionBudget":
		raw, found, _ := unstructured.NestedMap(item.Object, "spec", "selector")
		var ls metav1.LabelSelector
		if !found || runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &ls) != nil {
			return false
		}
		sel, err := metav1.LabelSelectorAsSelector(&ls)
		return err == nil && !sel.Empty() && sel.Matches(labels.Set(podLabels))
	default:
		sel, _, _ := unstructured.NestedStringMap(item.Object, "spec", "selector")
		return len(sel) > 0 && labels.SelectorFromSet(sel).Matches(labels.Set(podLabels))
	}
}

// podTemplateSpec returns the pod spec an object runs: a workload's
// template, a CronJob's job template, or a pod's own.
func podTemplateSpec(obj *unstructured.Unstructured) map[string]any {
	for _, path := range [][]string{{"spec", "template", "spec"}, {"spec", "jobTemplate", "spec", "template", "spec"}} {
		if m, found, _ := unstructured.NestedMap(obj.Object, path...); found {
			return m
		}
	}
	if obj.GetKind() == "Pod" {
		m, _, _ := unstructured.NestedMap(obj.Object, "spec")
		return m
	}
	return nil
}

func podTemplateLabels(obj *unstructured.Unstructured) map[string]string {
	for _, path := range [][]string{{"spec", "template", "metadata", "labels"}, {"spec", "jobTemplate", "spec", "template", "metadata", "labels"}} {
		if m, found, _ := unstructured.NestedStringMap(obj.Object, path...); found {
			return m
		}
	}
	return obj.GetLabels()
}

// mounted adds the changes of the ConfigMaps and Secrets an object's pods
// mount or read, through metadata only: their data is never fetched.
func (r *changeRun) mounted(ctx context.Context, obj *unstructured.Unstructured) {
	cms, secrets := mountedConfig(podTemplateSpec(obj))
	var tasks []func()
	total := len(cms) + len(secrets)
	for _, set := range []struct {
		group, kind string
		names       []string
	}{{"", "ConfigMap", cms}, {"", "Secret", secrets}} {
		k, ok := r.b.Catalog.Snapshot().Preferred(set.group, set.kind)
		if !ok {
			continue
		}
		for _, name := range set.names {
			if len(tasks) >= changesMaxMounted {
				break
			}
			tasks = append(tasks, func() {
				meta, err := r.meta(ctx, kube.Query{Backend: r.b, Kind: k, Namespace: obj.GetNamespace(), Name: name})
				if err != nil {
					r.fail(objectRef(k, name), err)
					return
				}
				r.add(timeline.ObjectEntries(k.GVK.Kind, objectRef(k, name), &meta, r.opt)...)
			})
		}
	}
	if total > changesMaxMounted {
		r.note(fmt.Sprintf("Followed %d of %d mounted ConfigMaps and Secrets.", changesMaxMounted, total))
	}
	r.parallel(tasks)
}

// mountedConfig lists the ConfigMaps and Secrets a pod spec names, in
// volumes, projected volumes, envFrom and env references.
func mountedConfig(spec map[string]any) (configMaps, secrets []string) {
	cm, sec := map[string]bool{}, map[string]bool{}
	str := func(m map[string]any, path ...string) string {
		s, _, _ := unstructured.NestedString(m, path...)
		return s
	}
	items := func(path ...string) []map[string]any {
		raw, _, _ := unstructured.NestedSlice(spec, path...)
		var out []map[string]any
		for _, v := range raw {
			if m, ok := v.(map[string]any); ok {
				out = append(out, m)
			}
		}
		return out
	}
	mark := func(set map[string]bool, name string) {
		if name != "" {
			set[name] = true
		}
	}
	source := func(m map[string]any) {
		mark(cm, str(m, "configMap", "name"))
		mark(sec, str(m, "secret", "secretName"))
		mark(sec, str(m, "secret", "name"))
	}
	for _, v := range items("volumes") {
		source(v)
		raw, _, _ := unstructured.NestedSlice(v, "projected", "sources")
		for _, p := range raw {
			if m, ok := p.(map[string]any); ok {
				source(m)
			}
		}
	}
	for _, field := range []string{"initContainers", "containers"} {
		for _, c := range items(field) {
			raw, _, _ := unstructured.NestedSlice(c, "envFrom")
			for _, e := range raw {
				if m, ok := e.(map[string]any); ok {
					mark(cm, str(m, "configMapRef", "name"))
					mark(sec, str(m, "secretRef", "name"))
				}
			}
			env, _, _ := unstructured.NestedSlice(c, "env")
			for _, e := range env {
				if m, ok := e.(map[string]any); ok {
					mark(cm, str(m, "valueFrom", "configMapKeyRef", "name"))
					mark(sec, str(m, "valueFrom", "secretKeyRef", "name"))
				}
			}
		}
	}
	keys := func(set map[string]bool) []string {
		out := make([]string, 0, len(set))
		for n := range set {
			out = append(out, n)
		}
		slices.Sort(out)
		return out
	}
	return keys(cm), keys(sec)
}

// revisions adds a workload's rollouts: each revision that came into
// being in the window, with a diff of its template against the one before.
func (r *changeRun) revisions(ctx context.Context, q kube.Query, obj *unstructured.Unstructured) {
	h, err := r.s.history(ctx, q, obj)
	if err != nil {
		r.fail("revisions of "+objectRef(q.Kind, q.Name), err)
		return
	}
	for _, n := range h.notes() {
		r.note(n)
	}
	r.add(revisionEntries(objectRef(q.Kind, q.Name), h.revs, r.opt)...)
}

// revisionEntries turns a workload's revisions, oldest first, into entries
// for those in the window.
func revisionEntries(ref string, revs []Revision, opt timeline.Options) []timeline.Entry {
	var out []timeline.Entry
	var prev *Revision
	for _, rev := range revs {
		last := prev
		prev = &rev
		at := revisionTime(rev)
		if !opt.In(at) {
			continue
		}
		e := timeline.Entry{Time: at, Object: ref, Change: fmt.Sprintf("rollout: revision %d (%s)", rev.Number, TemplateImages(rev.Template)), By: cmp.Or(rev.ChangeCause, "-")}
		if last != nil {
			prev := *last
			e.Change = fmt.Sprintf("rollout: revision %d → %d", prev.Number, rev.Number)
			if pi, ci := TemplateImages(prev.Template), TemplateImages(rev.Template); pi != ci {
				e.Change += fmt.Sprintf(" (images %s → %s)", pi, ci)
			}
			e.Detail = templateDiff(prev, rev)
			if e.Detail == "" {
				e.Change += " (template unchanged)"
			}
		}
		out = append(out, e)
	}
	return out
}

// revisionTime is when a revision took effect: its creation, or for a
// ReplicaSet a rollback renumbered, when its revision annotation was set.
func revisionTime(rev Revision) time.Time {
	if rev.Source.GetAnnotations()[revisionHistoryAnno] != "" {
		if at, ok := timeline.OwnedAt(rev.Source, "metadata", "annotations", RevisionAnnotation); ok {
			return at
		}
	}
	return rev.Source.GetCreationTimestamp().Time
}

func templateDiff(prev, cur Revision) string {
	a, errA := output.Encode(prev.Template, output.FormatYAML)
	b, errB := output.Encode(cur.Template, output.FormatYAML)
	if errA != nil || errB != nil {
		return ""
	}
	diff := textdiff.Unified(fmt.Sprintf("revision %d", prev.Number), fmt.Sprintf("revision %d", cur.Number), a, b, 3)
	return timeline.CapLines(diff, changesDiffLines)
}

// eventEntries turns the notable events in the window into entries.
func eventEntries(items []unstructured.Unstructured, opt timeline.Options) []timeline.Entry {
	var out []timeline.Entry
	for _, e := range items {
		typ, _, _ := unstructured.NestedString(e.Object, "type")
		reason, _, _ := unstructured.NestedString(e.Object, "reason")
		at := eventTime(e)
		if !opt.In(at) || !timeline.KeepEvent(typ, reason) {
			continue
		}
		kind, _, _ := unstructured.NestedString(e.Object, "involvedObject", "kind")
		name, _, _ := unstructured.NestedString(e.Object, "involvedObject", "name")
		msg, _, _ := unstructured.NestedString(e.Object, "message")
		by, _, _ := unstructured.NestedString(e.Object, "source", "component")
		if by == "" {
			by, _, _ = unstructured.NestedString(e.Object, "reportingComponent")
		}
		change := typ + " " + reason + ": " + msg
		if n := eventCount(e); n > 1 {
			change += " (x" + strconv.FormatInt(n, 10) + ")"
		}
		out = append(out, timeline.Entry{Time: at, Object: strings.ToLower(kind) + "/" + name, Change: change, By: cmp.Or(by, "-")})
	}
	return out
}

// restartEntries reports each container whose last termination falls in
// the window.
func restartEntries(pod *unstructured.Unstructured, opt timeline.Options) []timeline.Entry {
	var out []timeline.Entry
	for _, field := range []string{"initContainerStatuses", "containerStatuses"} {
		statuses, _, _ := unstructured.NestedSlice(pod.Object, "status", field)
		for _, v := range statuses {
			cs, ok := v.(map[string]any)
			if !ok {
				continue
			}
			term, _, _ := unstructured.NestedMap(cs, "lastState", "terminated")
			finished, _ := term["finishedAt"].(string)
			at, err := time.Parse(time.RFC3339, finished)
			if err != nil || !opt.In(at) {
				continue
			}
			out = append(out, timeline.Entry{
				Time:   at,
				Object: "pod/" + pod.GetName(),
				Change: fmt.Sprintf("container %s terminated: %s (exit %s), restarts %s", output.Cell(cs["name"]), output.Cell(term["reason"]), output.Cell(term["exitCode"]), output.Cell(cs["restartCount"])),
				By:     "kubelet",
			})
		}
	}
	return out
}
