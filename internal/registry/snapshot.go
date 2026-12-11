package registry

import (
	"cmp"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Snapshot is an immutable view of the kinds a cluster served at one moment.
type Snapshot struct {
	// Generation increases by one with every published change.
	Generation uint64
	// Time is when this snapshot was built. A rediscovery that finds
	// nothing changed keeps the previous snapshot, and so its Time.
	Time time.Time

	kinds       []Kind // sorted by group, version, resource
	byKey       map[string]int
	byGVK       map[schema.GroupVersionKind]int
	byPreferred map[groupKind]int
	failed      map[schema.GroupVersion]string // discovery errors by group-version
}

// groupKind keys the preferred-version index.
type groupKind struct{ group, kind string }

// FailedGroup is a group-version whose discovery failed. Kinds it served
// before are kept, as of the last successful discovery.
type FailedGroup struct {
	GroupVersion schema.GroupVersion
	Err          string
}

// NewSnapshot returns a snapshot of the given kinds with generation gen.
// Registries build their own; this is for tests and fixed catalogs.
func NewSnapshot(gen uint64, kinds ...Kind) *Snapshot {
	return newSnapshot(slices.Clone(kinds), gen, time.Now())
}

// NewSnapshotWithFailures is NewSnapshot with failed group-versions.
func NewSnapshotWithFailures(gen uint64, failed map[schema.GroupVersion]error, kinds ...Kind) *Snapshot {
	s := NewSnapshot(gen, kinds...)
	s.failed = failureMessages(failed)
	return s
}

func failureMessages(failed map[schema.GroupVersion]error) map[schema.GroupVersion]string {
	if len(failed) == 0 {
		return nil
	}
	m := make(map[schema.GroupVersion]string, len(failed))
	for gv, err := range failed {
		m[gv] = err.Error()
	}
	return m
}

// Failed returns the group-versions whose last discovery failed, sorted.
func (s *Snapshot) Failed() []FailedGroup {
	out := make([]FailedGroup, 0, len(s.failed))
	for gv, err := range s.failed {
		out = append(out, FailedGroup{GroupVersion: gv, Err: err})
	}
	slices.SortFunc(out, func(a, b FailedGroup) int { return cmp.Compare(a.GroupVersion.String(), b.GroupVersion.String()) })
	return out
}

func newSnapshot(kinds []Kind, gen uint64, at time.Time) *Snapshot {
	slices.SortFunc(kinds, func(a, b Kind) int {
		return cmp.Or(
			cmp.Compare(a.GVK.Group, b.GVK.Group),
			cmp.Compare(a.GVK.Version, b.GVK.Version),
			cmp.Compare(a.Resource, b.Resource),
		)
	})
	s := &Snapshot{
		Generation:  gen,
		Time:        at,
		kinds:       kinds,
		byKey:       make(map[string]int, len(kinds)),
		byGVK:       make(map[schema.GroupVersionKind]int, len(kinds)),
		byPreferred: map[groupKind]int{},
	}
	for i, k := range kinds {
		s.byKey[k.Key()] = i
		// The first kind in sort order wins, as a linear scan would.
		if _, ok := s.byGVK[k.GVK]; !ok {
			s.byGVK[k.GVK] = i
		}
		if gk := (groupKind{k.GVK.Group, k.GVK.Kind}); k.Preferred {
			if _, ok := s.byPreferred[gk]; !ok {
				s.byPreferred[gk] = i
			}
		}
	}
	return s
}

// Kinds returns every kind, sorted by group, version and resource. The
// slice is a copy; the Kind values share their slice fields with the
// snapshot and must not be modified.
func (s *Snapshot) Kinds() []Kind {
	return slices.Clone(s.kinds)
}

// Len returns the number of kinds.
func (s *Snapshot) Len() int {
	return len(s.kinds)
}

// Lookup returns the kind for a group/version/resource.
func (s *Snapshot) Lookup(gvr schema.GroupVersionResource) (Kind, bool) {
	i, ok := s.byKey[gvr.Group+"/"+gvr.Version+"/"+gvr.Resource]
	if !ok {
		return Kind{}, false
	}
	return s.kinds[i], true
}

// ForGVK returns the kind served for an exact group/version/kind, as named
// by a manifest's apiVersion and kind.
func (s *Snapshot) ForGVK(gvk schema.GroupVersionKind) (Kind, bool) {
	i, ok := s.byGVK[gvk]
	if !ok {
		return Kind{}, false
	}
	return s.kinds[i], true
}

// Preferred returns the preferred-version kind for a group and kind name.
func (s *Snapshot) Preferred(group, kind string) (Kind, bool) {
	i, ok := s.byPreferred[groupKind{group, kind}]
	if !ok {
		return Kind{}, false
	}
	return s.kinds[i], true
}

// Change describes how one snapshot differs from the previous one.
//
// Subscribers may receive coalesced changes: when a consumer falls behind,
// intermediate changes are replaced by the latest one. Consumers that need
// an exact history should diff snapshots themselves.
type Change struct {
	Added, Removed, Updated []Kind
	// FailuresChanged reports that the set of group-versions failing
	// discovery changed (see Snapshot.Failed), with or without kind changes.
	FailuresChanged bool
	Snapshot        *Snapshot
}

// Empty reports whether no kind changed. A change of failures alone is
// Empty.
func (c Change) Empty() bool {
	return len(c.Added) == 0 && len(c.Removed) == 0 && len(c.Updated) == 0
}

// diff compares two snapshots. A nil old snapshot means everything in next
// was added.
func diff(old, next *Snapshot) Change {
	ch := Change{Snapshot: next}
	if old == nil {
		ch.Added = next.Kinds()
		return ch
	}
	for _, k := range next.kinds {
		prev, ok := old.Lookup(k.GVR())
		switch {
		case !ok:
			ch.Added = append(ch.Added, k)
		case !prev.equal(k):
			ch.Updated = append(ch.Updated, k)
		}
	}
	for _, k := range old.kinds {
		if _, ok := next.Lookup(k.GVR()); !ok {
			ch.Removed = append(ch.Removed, k)
		}
	}
	return ch
}

// CRDInfo is what the registry learns about a kind from its
// CustomResourceDefinition rather than from discovery.
type CRDInfo struct {
	// PrinterColumns and SpecFields are keyed by version.
	PrinterColumns map[string][]string
	SpecFields     map[string][]string
}

// hints are facts read from CRDs and APIServices, used to
// classify and enrich discovered kinds.
type hints struct {
	crds       map[schema.GroupResource]CRDInfo
	aggregated map[schema.GroupVersion]bool
}

// discovered is the raw output of one discovery pass.
type discovered struct {
	groups []*metav1.APIGroup
	lists  []*metav1.APIResourceList
	// failed lists group-versions whose discovery failed. Their kinds are
	// carried over from the previous snapshot instead of being dropped.
	failed map[schema.GroupVersion]error
}

// build turns a discovery pass into a snapshot.
func build(d discovered, prev *Snapshot, h hints, gen uint64, at time.Time) *Snapshot {
	preferred := make(map[string]string, len(d.groups))
	for _, g := range d.groups {
		preferred[g.Name] = g.PreferredVersion.Version
	}

	var kinds []Kind
	for _, list := range d.lists {
		gv, err := schema.ParseGroupVersion(list.GroupVersion)
		if err != nil {
			continue
		}
		kinds = append(kinds, kindsFromList(gv, list.APIResources, preferred[gv.Group] == gv.Version, h)...)
	}

	if prev != nil {
		for _, k := range prev.kinds {
			if _, failed := d.failed[k.GVK.GroupVersion()]; failed {
				kinds = append(kinds, k)
			}
		}
	}
	s := newSnapshot(kinds, gen, at)
	s.failed = failureMessages(d.failed)
	return s
}

func kindsFromList(gv schema.GroupVersion, resources []metav1.APIResource, preferred bool, h hints) []Kind {
	subresources := map[string][]string{}
	for _, r := range resources {
		if parent, sub, ok := strings.Cut(r.Name, "/"); ok {
			subresources[parent] = append(subresources[parent], sub)
		}
	}

	var kinds []Kind
	for _, r := range resources {
		if strings.Contains(r.Name, "/") {
			continue
		}
		k := Kind{
			GVK:          gv.WithKind(r.Kind),
			Resource:     r.Name,
			Singular:     cmp.Or(r.SingularName, strings.ToLower(r.Kind)),
			Namespaced:   r.Namespaced,
			Verbs:        sortedCopy(r.Verbs),
			ShortNames:   sortedCopy(r.ShortNames),
			Categories:   sortedCopy(r.Categories),
			Subresources: sortedCopy(subresources[r.Name]),
			Preferred:    preferred,
		}
		if info, ok := h.crds[schema.GroupResource{Group: gv.Group, Resource: r.Name}]; ok {
			k.Source = SourceCRD
			k.PrinterColumns = info.PrinterColumns[gv.Version]
			k.SpecFields = info.SpecFields[gv.Version]
		} else if h.aggregated[gv] {
			k.Source = SourceAggregated
		}
		kinds = append(kinds, k)
	}
	return kinds
}

func sortedCopy(s []string) []string {
	if len(s) == 0 {
		return nil
	}
	c := slices.Clone(s)
	slices.Sort(c)
	return c
}

// FailureNote phrases the group-versions failing discovery for an error
// about a kind that wasn't found, since it may be served by one of them:
// "discovery failed for metrics.k8s.io/v1beta1 (503): kinds there may be
// missing". It is empty when discovery is complete.
func (s *Snapshot) FailureNote() string {
	failed := s.Failed()
	if len(failed) == 0 {
		return ""
	}
	parts := make([]string, 0, len(failed))
	for _, f := range failed {
		parts = append(parts, f.GroupVersion.String()+" ("+f.Err+")")
	}
	return "discovery failed for " + strings.Join(parts, ", ") + ": kinds there may be missing"
}

// Failing reports whether discovery of gv failed in the last refresh.
func (s *Snapshot) Failing(gv schema.GroupVersion) bool {
	_, ok := s.failed[gv]
	return ok
}
