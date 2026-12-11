package timeline

import (
	"cmp"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/duration"

	"github.com/scrothers/kubemcp/internal/output"
)

// Entry is one change on the timeline.
type Entry struct {
	// Time is when the change happened.
	Time time.Time
	// Object names what changed, as kind/name.
	Object string
	// Change is a one-line summary.
	Change string
	// By is who or what made the change: a field manager, a controller, or
	// "-" when unknown.
	By string
	// Detail is optional multi-line text, such as a diff, shown below the
	// table.
	Detail string
}

// Options bound and shape the entries built from an object.
type Options struct {
	// Since is the start of the window; older changes are dropped.
	Since time.Time
	// IncludeStatus keeps managedFields entries that only touch status.
	IncludeStatus bool
	// Depth is how many levels FieldPaths keeps; 0 means DefaultDepth.
	Depth int
}

// In reports whether t is inside the window.
func (o Options) In(t time.Time) bool { return !t.IsZero() && !t.Before(o.Since) }

const (
	// maxPaths is the most field paths one entry lists.
	maxPaths = 6
	// maxChange caps a change cell.
	maxChange = 240
	// foldCreate is how soon after creation a managedFields entry counts as
	// part of the creation.
	foldCreate = 2 * time.Second
)

// ObjectEntries returns an object's lifecycle and field-change entries.
func ObjectEntries(kind, ref string, m metav1.Object, o Options) []Entry {
	return append(Lifecycle(ref, m, o), FieldChanges(kind, ref, m, o)...)
}

// Lifecycle returns the entries for an object's creation and deletion, if
// they fall in the window. The creator is guessed from the earliest field
// manager.
func Lifecycle(ref string, m metav1.Object, o Options) []Entry {
	var out []Entry
	if created := m.GetCreationTimestamp().Time; o.In(created) {
		by := "-"
		var first time.Time
		for _, mf := range m.GetManagedFields() {
			if mf.Time != nil && (first.IsZero() || mf.Time.Time.Before(first)) {
				first, by = mf.Time.Time, clean(mf.Manager, maxSegment)
			}
		}
		out = append(out, Entry{Time: created, Object: ref, Change: "created", By: cmp.Or(by, "-")})
	}
	if d := m.GetDeletionTimestamp(); d != nil && o.In(d.Time) {
		change := "deletion requested"
		if f := m.GetFinalizers(); len(f) > 0 {
			names := make([]string, len(f))
			for i, n := range f {
				names[i] = clean(n, maxSegment)
			}
			change += " (waiting on finalizers: " + strings.Join(names, ", ") + ")"
		}
		out = append(out, Entry{Time: d.Time, Object: ref, Change: change, By: "-"})
	}
	return out
}

// FieldChanges returns one entry per managedFields entry in the window:
// the manager and the fields it set. Entries that only touch status are
// left out unless o.IncludeStatus is set, and so are entries made within
// moments of the object's creation, which Lifecycle reports. For ConfigMap
// and Secret, data fields are named by key only.
func FieldChanges(kind, ref string, m metav1.Object, o Options) []Entry {
	created := m.GetCreationTimestamp().Time
	var out []Entry
	for _, mf := range m.GetManagedFields() {
		if mf.Time == nil || !o.In(mf.Time.Time) || mf.FieldsV1 == nil {
			continue
		}
		if o.In(created) && mf.Time.Sub(created) < foldCreate {
			continue
		}
		paths, err := FieldPaths(mf.FieldsV1.GetRawBytes(), kind, o.Depth)
		if err != nil {
			paths = []string{"(unreadable fields)"}
		}
		if !o.IncludeStatus && (mf.Subresource == "status" || onlyStatus(paths)) {
			continue
		}
		if len(paths) == 0 {
			continue
		}
		by := cmp.Or(clean(mf.Manager, maxSegment), "-")
		if mf.Subresource != "" {
			by += " (" + clean(mf.Subresource, maxSegment) + ")"
		}
		out = append(out, Entry{Time: mf.Time.Time, Object: ref, Change: verb(mf.Operation) + " " + listPaths(paths), By: by})
	}
	return out
}

// OwnedAt returns when a field manager last set the field at path, such
// as "metadata", "annotations", "a/b", or false if none owns it. Status
// subresource entries are ignored.
func OwnedAt(m metav1.Object, path ...string) (time.Time, bool) {
	var at time.Time
	for _, mf := range m.GetManagedFields() {
		if mf.Time == nil || mf.FieldsV1 == nil || mf.Subresource == "status" || !mf.Time.After(at) {
			continue
		}
		var doc map[string]any
		if json.Unmarshal(mf.FieldsV1.GetRawBytes(), &doc) == nil && hasPath(doc, path) {
			at = mf.Time.Time
		}
	}
	return at, !at.IsZero()
}

func onlyStatus(paths []string) bool {
	return len(paths) > 0 && !slices.ContainsFunc(paths, func(p string) bool {
		return p != "status" && !strings.HasPrefix(p, "status.")
	})
}

func verb(op metav1.ManagedFieldsOperationType) string {
	switch op {
	case metav1.ManagedFieldsOperationApply:
		return "applied"
	case metav1.ManagedFieldsOperationUpdate:
		return "updated"
	}
	return cmp.Or(strings.ToLower(clean(string(op), maxSegment)), "changed")
}

func listPaths(paths []string) string {
	if len(paths) <= maxPaths {
		return strings.Join(paths, ", ")
	}
	return strings.Join(paths[:maxPaths], ", ") + fmt.Sprintf(" (+%d more)", len(paths)-maxPaths)
}

// KeepEvent reports whether an event belongs on the timeline: every
// Warning, and the Normal events that mark a change of state.
func KeepEvent(eventType, reason string) bool {
	if eventType == "Warning" {
		return true
	}
	switch reason {
	case "ScalingReplicaSet", "SuccessfulRescale", "Killing", "SuccessfulDelete", "Evicted":
		return true
	}
	return false
}

// CapLines keeps the first n lines of s, noting how many it dropped.
func CapLines(s string, n int) string {
	lines := strings.Split(strings.TrimSuffix(s, "\n"), "\n")
	if len(lines) <= n {
		return s
	}
	return strings.Join(lines[:n], "\n") + fmt.Sprintf("\n… %d more lines\n", len(lines)-n)
}

// Merge combines entry lists into one, oldest first, without duplicates.
func Merge(lists ...[]Entry) []Entry {
	var all []Entry
	for _, l := range lists {
		all = append(all, l...)
	}
	slices.SortStableFunc(all, func(a, b Entry) int {
		return cmp.Or(a.Time.Compare(b.Time), cmp.Compare(a.Object, b.Object), cmp.Compare(a.Change, b.Change), cmp.Compare(a.By, b.By))
	})
	return slices.CompactFunc(all, func(a, b Entry) bool {
		return a.Time.Equal(b.Time) && a.Object == b.Object && a.Change == b.Change && a.By == b.By
	})
}

// Report is entries rendered for output.
type Report struct {
	// Table is the AGE OBJECT BY CHANGE table, oldest first.
	Table string
	// Details holds the entries' Detail text, numbered as the table cites
	// it; empty if no entry has any.
	Details string
	// Shown and Total are how many entries the report has and how many it
	// was given; the oldest are dropped past the limit.
	Shown, Total int
}

// Render formats merged entries as a table with a details section. A
// limit above zero keeps only the newest entries. Cluster-supplied text is
// flattened to single lines, and details are indented, so they can't pose
// as structure.
func Render(entries []Entry, now time.Time, limit int) Report {
	r := Report{Total: len(entries)}
	if limit > 0 && len(entries) > limit {
		entries = entries[len(entries)-limit:]
	}
	r.Shown = len(entries)
	rows := make([][]string, 0, len(entries))
	var details strings.Builder
	n := 0
	for _, e := range entries {
		change := clean(e.Change, maxChange)
		if e.Detail != "" {
			n++
			change += " (details [" + strconv.Itoa(n) + "])"
			fmt.Fprintf(&details, "[%d] %s: %s\n", n, clean(e.Object, maxChange), clean(e.Change, maxChange))
			for _, l := range strings.Split(strings.TrimSuffix(e.Detail, "\n"), "\n") {
				details.WriteString("    " + strings.Map(noControl, l) + "\n")
			}
		}
		// CHANGE goes last: it is the long column, and tabwriter would
		// otherwise pad every row out to the longest message.
		rows = append(rows, []string{age(now.Sub(e.Time)), clean(e.Object, maxChange), cmp.Or(clean(e.By, maxSegment), "-"), change})
	}
	r.Table = output.Columns([]string{"AGE", "OBJECT", "BY", "CHANGE"}, rows)
	if details.Len() > 0 {
		r.Details = "Details:\n" + details.String()
	}
	return r
}

func noControl(r rune) rune {
	if r == '\t' || r >= ' ' && r != 0x7f && (r < 0x80 || r > 0x9f) {
		return r
	}
	return ' '
}

func age(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	return duration.HumanDuration(d)
}
