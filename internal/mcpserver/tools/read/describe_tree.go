package read

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/registry"
)

// Owner tree limits: how deep and long a describe's Owns block gets, and
// how much listing one describe call may do to build it.
const (
	treeDepth    = 4
	treeLines    = 50
	treePage     = 500
	treeParallel = 8
	treeBudget   = 10 * time.Second // for the whole describe call

	// treeMaxCRDKinds is the most custom kinds of the owner's own group scanned.
	treeMaxCRDKinds = 30
)

// childKinds are what the built-in controllers create, by group/Kind.
var childKinds = map[string][]string{
	"apps/Deployment":  {"apps/ReplicaSet"},
	"apps/ReplicaSet":  {"/Pod"},
	"apps/StatefulSet": {"/Pod"},
	"apps/DaemonSet":   {"/Pod"},
	"batch/CronJob":    {"batch/Job"},
	"batch/Job":        {"/Pod"},
	"/Service":         {"discovery.k8s.io/EndpointSlice"},
}

// operatorKinds are the built-in kinds operators commonly create for a
// custom resource, scanned (with their own children) under a CRD owner.
var operatorKinds = []string{
	"/Pod", "/Service", "/ConfigMap", "/Secret", "/PersistentVolumeClaim",
	"apps/Deployment", "apps/StatefulSet", "batch/Job",
}

// ownedObj is one object in an owner tree.
type ownedObj struct {
	kind   registry.Kind
	name   string
	ns     string
	uid    types.UID
	status string // a pod's status column, else empty
}

// ref is the object's Kind/name.
func (o ownedObj) ref() string { return o.kind.GVK.Kind + "/" + o.name }

// ownerTree finds the objects an object owns, for one describe call. Each
// kind is listed at most once per namespace, by metadata (server-side
// Table rows), so Secret data is never fetched.
type ownerTree struct {
	b        *kube.Backend
	now      time.Time
	deadline time.Time // when listing stops, shared by the whole call

	mu       sync.Mutex
	listed   map[string]bool // namespace + " " + group/Kind
	children map[types.UID][]ownedObj
	notes    []string
}

func newOwnerTree(b *kube.Backend, now time.Time) *ownerTree {
	return &ownerTree{b: b, now: now, deadline: time.Now().Add(treeBudget), listed: map[string]bool{}, children: map[types.UID][]ownedObj{}}
}

func groupKind(k registry.Kind) string { return k.GVK.Group + "/" + k.GVK.Kind }

// kindsFor returns the kinds to scan for what an object of kind k owns:
// the built-in children (transitively), and for a custom resource every
// custom kind of its scope plus common operator outputs.
func (t *ownerTree) kindsFor(k registry.Kind) []registry.Kind {
	snap := t.b.Catalog.Snapshot()
	seen := map[string]bool{}
	var keys []string
	var visit func(key string)
	visit = func(key string) {
		for _, c := range childKinds[key] {
			if !seen[c] {
				seen[c] = true
				keys = append(keys, c)
				visit(c)
			}
		}
	}
	visit(groupKind(k))
	if k.Source == registry.SourceCRD {
		// Operators put their own kinds in their own API group, so scanning
		// only that group keeps the cost off the rest of the cluster's CRDs.
		skipped, taken := 0, 0
		for _, ck := range snap.Kinds() {
			if ck.Source != registry.SourceCRD || !ck.Preferred || ck.Namespaced != k.Namespaced || seen[groupKind(ck)] {
				continue
			}
			if ck.GVK.Group != k.GVK.Group || taken >= treeMaxCRDKinds {
				skipped++
				continue
			}
			taken++
			seen[groupKind(ck)] = true
			keys = append(keys, groupKind(ck))
		}
		if skipped > 0 {
			t.note(fmt.Sprintf("%d other custom kinds were not scanned (only kinds in %s, up to %d, are)", skipped, k.GVK.Group, treeMaxCRDKinds))
		}
		if k.Namespaced {
			for _, ok := range operatorKinds {
				if !seen[ok] {
					seen[ok] = true
					keys = append(keys, ok)
				}
				visit(ok)
			}
		}
	}
	var kinds []registry.Kind
	for _, key := range keys {
		group, kind, _ := strings.Cut(key, "/")
		if pk, ok := snap.Preferred(group, kind); ok && pk.Supports("list") && pk.Namespaced == k.Namespaced {
			kinds = append(kinds, pk)
		}
	}
	return kinds
}

// ensure lists the kinds not yet listed in a namespace, in parallel,
// within the tree's time budget.
func (t *ownerTree) ensure(ctx context.Context, ns string, kinds []registry.Kind) {
	var todo []registry.Kind
	t.mu.Lock()
	for _, k := range kinds {
		key := ns + " " + groupKind(k)
		if !t.listed[key] {
			t.listed[key] = true
			todo = append(todo, k)
		}
	}
	t.mu.Unlock()
	if len(todo) == 0 {
		return
	}
	ctx, cancel := context.WithDeadline(ctx, t.deadline)
	defer cancel()
	sem := make(chan struct{}, treeParallel)
	var wg sync.WaitGroup
	for _, k := range todo {
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			t.scan(ctx, kube.Query{Backend: t.b, Kind: k, Namespace: ns, Limit: treePage})
		})
	}
	wg.Wait()
}

// scan lists one kind and indexes its objects by owner.
func (t *ownerTree) scan(ctx context.Context, q kube.Query) {
	tbl, err := q.Table(ctx, t.now)
	if err != nil {
		t.note(fmt.Sprintf("%s not scanned: %s", q.Kind.Resource, shortErr(err)))
		return
	}
	statusCol := -1
	if q.Kind.GVK.Group == "" && q.Kind.GVK.Kind == "Pod" {
		statusCol = slices.IndexFunc(tbl.ColumnDefinitions, func(c metav1.TableColumnDefinition) bool { return c.Name == "Status" })
	}
	if tbl.Continue != "" {
		t.note(fmt.Sprintf("only the first %d %s in namespace %s were scanned", treePage, q.Kind.Resource, q.Namespace))
	}
	unreadable := t.index(q, tbl, statusCol)
	if unreadable > 0 {
		t.note(fmt.Sprintf("%d %s rows in namespace %s were unreadable and skipped", unreadable, q.Kind.Resource, q.Namespace))
	}
}

// index records a table's objects by owner and returns how many rows it
// could not read.
func (t *ownerTree) index(q kube.Query, tbl *metav1.Table, statusCol int) (unreadable int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, row := range tbl.Rows {
		var obj struct {
			Metadata metav1.ObjectMeta `json:"metadata"`
		}
		if json.Unmarshal(row.Object.Raw, &obj) != nil {
			unreadable++
			continue
		}
		o := ownedObj{kind: q.Kind, name: obj.Metadata.Name, ns: q.Namespace, uid: obj.Metadata.UID}
		if statusCol >= 0 && statusCol < len(row.Cells) {
			o.status = fmt.Sprint(row.Cells[statusCol])
		}
		for _, ref := range obj.Metadata.OwnerReferences {
			t.children[ref.UID] = append(t.children[ref.UID], o)
		}
	}
	return unreadable
}

func (t *ownerTree) note(n string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if !slices.Contains(t.notes, n) {
		t.notes = append(t.notes, n)
	}
}

// shortErr is an error's first line, for a one-line note.
func shortErr(err error) string {
	s, _, _ := strings.Cut(err.Error(), "\n")
	return s
}

// treeNode is one object below an owner, in tree order.
type treeNode struct {
	depth  int // 1 for a direct child
	kind   registry.Kind
	ns     string
	name   string
	uid    types.UID
	status string // a pod's status column, else empty
}

// walk lists what obj owns, depth first with siblings sorted by Kind/name,
// down to treeDepth levels. With limit > 0 it returns at most limit nodes
// and counts the siblings it left out in more. ok is false when obj's kind
// can't own anything or obj has no UID, so there is no tree to show.
func (t *ownerTree) walk(ctx context.Context, k registry.Kind, obj *unstructured.Unstructured, limit int) (nodes []treeNode, more int, ok bool) {
	kinds := t.kindsFor(k)
	if len(kinds) == 0 || obj.GetUID() == "" {
		return nil, 0, false
	}
	t.ensure(ctx, obj.GetNamespace(), kinds)
	t.mu.Lock()
	defer t.mu.Unlock()
	visited := map[types.UID]bool{obj.GetUID(): true}
	var visit func(uid types.UID, depth int)
	visit = func(uid types.UID, depth int) {
		kids := slices.Clone(t.children[uid])
		slices.SortFunc(kids, func(a, b ownedObj) int { return cmp.Compare(a.ref(), b.ref()) })
		for _, c := range kids {
			if visited[c.uid] {
				continue
			}
			visited[c.uid] = true
			if limit > 0 && len(nodes) >= limit {
				more++
				continue
			}
			nodes = append(nodes, treeNode{depth: depth, kind: c.kind, ns: c.ns, name: c.name, uid: c.uid, status: c.status})
			if depth < treeDepth {
				visit(c.uid, depth+1)
			}
		}
	}
	visit(obj.GetUID(), 1)
	return nodes, more, true
}

// describe writes an object's Owns block, if its kind can own anything.
func (t *ownerTree) describe(ctx context.Context, w *describeWriter, k registry.Kind, obj *unstructured.Unstructured) {
	nodes, more, ok := t.walk(ctx, k, obj, treeLines)
	if !ok {
		return
	}
	if len(nodes) == 0 {
		w.field(0, "Owns", "<none>")
		return
	}
	w.write("Owns:\n")
	for _, n := range nodes {
		line := strings.Repeat("  ", n.depth) + n.kind.GVK.Kind + "/" + n.name
		if n.status != "" {
			line += " (" + n.status + ")"
		}
		w.write(line + "\n")
	}
	if more > 0 {
		w.printf("  … %d more\n", more)
	}
}

// ownerChainDepth is the most controller owners ownerChain follows.
const ownerChainDepth = 4

// ownerChain returns obj's controller owners, nearest first, found by GET
// up to ownerChainDepth levels. Each owner's apiVersion and kind resolve
// through the catalog snapshot. An owner that can't be read ends the chain
// and adds a note.
func ownerChain(ctx context.Context, b *kube.Backend, obj *unstructured.Unstructured) (chain []*unstructured.Unstructured, notes []string) {
	snap := b.Catalog.Snapshot()
	cur := obj
	for range ownerChainDepth {
		ref := controllerRef(cur)
		if ref == nil {
			break
		}
		gv, err := schema.ParseGroupVersion(ref.APIVersion)
		if err != nil {
			notes = append(notes, fmt.Sprintf("owner %s/%s has an unreadable apiVersion %q", ref.Kind, ref.Name, ref.APIVersion))
			break
		}
		k, found := snap.ForGVK(gv.WithKind(ref.Kind))
		if !found {
			k, found = snap.Preferred(gv.Group, ref.Kind)
		}
		if !found {
			notes = append(notes, fmt.Sprintf("owner %s/%s: kind %s is not served by this cluster", ref.Kind, ref.Name, ref.Kind))
			break
		}
		ns := ""
		if k.Namespaced {
			ns = cur.GetNamespace()
		}
		owner, err := kube.Query{Backend: b, Kind: k, Namespace: ns, Name: ref.Name}.Get(ctx)
		if err != nil {
			notes = append(notes, fmt.Sprintf("owner %s/%s not read: %s", ref.Kind, ref.Name, shortErr(err)))
			break
		}
		chain = append(chain, owner)
		cur = owner
	}
	return chain, notes
}

// controllerRef returns obj's controlling owner reference, or nil.
func controllerRef(obj *unstructured.Unstructured) *metav1.OwnerReference {
	for _, r := range obj.GetOwnerReferences() {
		if r.Controller != nil && *r.Controller {
			return &r
		}
	}
	return nil
}

// trailer returns the notes about kinds the tree couldn't scan fully.
func (t *ownerTree) trailer() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.notes) == 0 {
		return nil
	}
	slices.Sort(t.notes)
	return []string{"Owner tree: " + strings.Join(t.notes, "; ")}
}
