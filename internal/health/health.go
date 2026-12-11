package health

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Severity says how much a finding matters to the object's availability.
type Severity int

// Severities, from least to most serious.
const (
	// Warning is worth knowing but doesn't stop the object working.
	Warning Severity = iota + 1
	// Degraded means the object works only in part.
	Degraded
	// Blocker means the object is not working because of this.
	Blocker
)

// String returns the severity's lowercase name.
func (s Severity) String() string {
	switch s {
	case Warning:
		return "warning"
	case Degraded:
		return "degraded"
	case Blocker:
		return "blocker"
	}
	return "unknown"
}

// LogWant asks the caller to read a container's log as evidence.
type LogWant struct {
	Pod       string
	Container string
	// Previous asks for the log of the container's last terminated run.
	Previous bool
}

// Finding is one problem found with an object.
type Finding struct {
	Severity Severity
	// Ref names the object as Kind/name.
	Ref string
	// Depth is how far below the object under diagnosis this one is. Check
	// leaves it zero for the caller to set.
	Depth   int
	Summary string
	// Evidence holds short supporting facts, such as a condition message.
	Evidence []string
	// Logs, if set, asks for log lines that would explain the finding.
	Logs *LogWant
}

// Rank orders findings with the most serious first and, among equals, the
// deepest first, since a root cause usually sits at the leaf of the owner
// tree. The order is total, so it doesn't depend on the input order.
func Rank(fs []Finding) {
	slices.SortStableFunc(fs, func(a, b Finding) int {
		return cmp.Or(
			cmp.Compare(b.Severity, a.Severity),
			cmp.Compare(b.Depth, a.Depth),
			cmp.Compare(a.Ref, b.Ref),
			cmp.Compare(a.Summary, b.Summary),
		)
	})
}

// Check returns the problems an object shows on its own and in its
// events. Events are the object's own (core/v1 Event objects); only
// Warning events count.
func Check(obj *unstructured.Unstructured, events []unstructured.Unstructured, now time.Time) []Finding {
	var fs []Finding
	add := func(more ...Finding) { fs = append(fs, more...) }
	switch obj.GetKind() {
	case "Pod":
		add(checkPod(obj, events, now)...)
	case "Deployment", "StatefulSet", "DaemonSet", "ReplicaSet":
		add(checkWorkload(obj)...)
	case "Job":
		add(checkJob(obj)...)
	case "CronJob":
		if suspended, _, _ := unstructured.NestedBool(obj.Object, "spec", "suspend"); suspended {
			add(finding(obj, Warning, "suspended: no new Jobs are created"))
		}
	case "PersistentVolumeClaim":
		add(checkPVC(obj)...)
	case "Node":
		add(checkNode(obj)...)
	}
	if obj.GetKind() != "Pod" {
		add(checkConditions(obj)...)
	}
	add(checkGeneration(obj)...)
	add(checkDeleting(obj, now)...)
	add(checkEvents(obj, events, fs, now)...)
	return fs
}

// Status is a short phrase for how an object is doing, such as "3/3 ready"
// for a workload or the phase for a Pod, for a line saying all is well.
func Status(obj *unstructured.Unstructured) string {
	switch obj.GetKind() {
	case "Deployment", "StatefulSet", "ReplicaSet":
		return fmt.Sprintf("%d/%d ready", intAt(obj, "status", "readyReplicas"), desired(obj))
	case "DaemonSet":
		return fmt.Sprintf("%d/%d ready", intAt(obj, "status", "numberReady"), intAt(obj, "status", "desiredNumberScheduled"))
	case "Pod", "PersistentVolumeClaim":
		return strAt(obj, "status", "phase")
	case "Job":
		return fmt.Sprintf("%d succeeded", intAt(obj, "status", "succeeded"))
	}
	return ""
}

func finding(obj *unstructured.Unstructured, sev Severity, summary string, evidence ...string) Finding {
	f := Finding{Severity: sev, Ref: ref(obj), Summary: clean(summary)}
	for _, e := range evidence {
		if e = clean(e); e != "" {
			f.Evidence = append(f.Evidence, e)
		}
	}
	return f
}

func ref(obj *unstructured.Unstructured) string { return obj.GetKind() + "/" + obj.GetName() }

// maxText caps one piece of cluster-supplied text.
const maxText = 240

// clean makes cluster-supplied text safe for one line of output: control
// characters become spaces, runs of space collapse, and long text is cut.
func clean(s string) string {
	s = strings.Join(strings.Fields(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)), " ")
	if r := []rune(s); len(r) > maxText {
		s = string(r[:maxText]) + "…"
	}
	return s
}

func strAt(obj *unstructured.Unstructured, path ...string) string {
	s, _, _ := unstructured.NestedString(obj.Object, path...)
	return s
}

func intAt(obj *unstructured.Unstructured, path ...string) int64 {
	n, _, _ := unstructured.NestedInt64(obj.Object, path...)
	return n
}

// condition is one status condition.
type condition struct{ Type, Status, Reason, Message string }

func conditions(obj *unstructured.Unstructured) []condition {
	raw, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	var out []condition
	for _, r := range raw {
		m, ok := r.(map[string]any)
		if !ok {
			continue
		}
		c := condition{}
		c.Type, _ = m["type"].(string)
		c.Status, _ = m["status"].(string)
		c.Reason, _ = m["reason"].(string)
		c.Message, _ = m["message"].(string)
		out = append(out, c)
	}
	return out
}

func conditionOf(obj *unstructured.Unstructured, typ string) (condition, bool) {
	for _, c := range conditions(obj) {
		if c.Type == typ {
			return c, true
		}
	}
	return condition{}, false
}

// Condition types that are healthy when True, and when False.
var (
	goodWhenTrue  = map[string]bool{"Ready": true, "Available": true, "Progressing": true, "Healthy": true}
	goodWhenFalse = map[string]bool{
		"ReplicaFailure": true, "Degraded": true, "Stalled": true,
		"MemoryPressure": true, "DiskPressure": true, "PIDPressure": true, "NetworkUnavailable": true,
	}
)

// checkConditions reports conditions that are in their bad state.
func checkConditions(obj *unstructured.Unstructured) []Finding {
	var fs []Finding
	for _, c := range conditions(obj) {
		bad := (goodWhenTrue[c.Type] && c.Status != "True") || (goodWhenFalse[c.Type] && c.Status == "True")
		if !bad {
			continue
		}
		if obj.GetKind() == "Node" && goodWhenFalse[c.Type] {
			continue // node pressure is reported by checkNode
		}
		sev := Degraded
		switch {
		case c.Reason == "ProgressDeadlineExceeded":
			sev = Blocker
		case c.Type == "Progressing" && c.Status == "False":
			sev = Degraded
		case c.Type == "Stalled":
			sev = Blocker
		}
		summary := fmt.Sprintf("condition %s is %s", c.Type, c.Status)
		if c.Reason != "" {
			summary += " (" + c.Reason + ")"
		}
		fs = append(fs, finding(obj, sev, summary, c.Message))
	}
	return fs
}

// checkGeneration reports a controller that hasn't seen the latest spec.
func checkGeneration(obj *unstructured.Unstructured) []Finding {
	observed, found, _ := unstructured.NestedInt64(obj.Object, "status", "observedGeneration")
	if !found || observed >= obj.GetGeneration() {
		return nil
	}
	return []Finding{finding(obj, Warning, fmt.Sprintf("controller has not observed the latest spec (generation %d, observed %d)", obj.GetGeneration(), observed))}
}

// stuckDeleting is how long an object may be terminating before it counts
// as stuck.
const stuckDeleting = 30 * time.Second

// checkDeleting reports an object held by finalizers.
func checkDeleting(obj *unstructured.Unstructured, now time.Time) []Finding {
	ts := obj.GetDeletionTimestamp()
	if ts == nil || now.Sub(ts.Time) < stuckDeleting {
		return nil
	}
	f := obj.GetFinalizers()
	if len(f) == 0 {
		return []Finding{finding(obj, Warning, "deleting for "+ago(now.Sub(ts.Time)))}
	}
	return []Finding{finding(obj, Degraded, "stuck deleting for "+ago(now.Sub(ts.Time))+", held by finalizers", strings.Join(f, ", "))}
}

// ago renders a duration coarsely, as 45s, 5m, 3h or 2d.
func ago(d time.Duration) string {
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", max(int(d.Seconds()), 0))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	return fmt.Sprintf("%dd", int(d.Hours()/24))
}

func checkPVC(obj *unstructured.Unstructured) []Finding {
	switch phase := strAt(obj, "status", "phase"); phase {
	case "Pending":
		return []Finding{finding(obj, Blocker, "claim is Pending: no volume is bound to it")}
	case "Lost":
		return []Finding{finding(obj, Blocker, "claim is Lost: its volume no longer exists")}
	}
	return nil
}

func checkNode(obj *unstructured.Unstructured) []Finding {
	var fs []Finding
	if c, ok := conditionOf(obj, "Ready"); ok && c.Status != "True" {
		fs = append(fs, finding(obj, Blocker, "node is NotReady ("+cmp.Or(c.Reason, "status "+c.Status)+")", c.Message))
	}
	for _, c := range conditions(obj) {
		if goodWhenFalse[c.Type] && c.Status == "True" {
			fs = append(fs, finding(obj, Warning, "node reports "+c.Type, c.Message))
		}
	}
	if unschedulable, _, _ := unstructured.NestedBool(obj.Object, "spec", "unschedulable"); unschedulable {
		fs = append(fs, finding(obj, Warning, "node is cordoned: no new pods are scheduled to it"))
	}
	return fs
}

func checkJob(obj *unstructured.Unstructured) []Finding {
	var fs []Finding
	if c, ok := conditionOf(obj, "Failed"); ok && c.Status == "True" {
		fs = append(fs, finding(obj, Blocker, "job failed ("+cmp.Or(c.Reason, "Failed")+")", c.Message,
			fmt.Sprintf("%d failed pods, %d succeeded", intAt(obj, "status", "failed"), intAt(obj, "status", "succeeded"))))
	}
	if suspended, _, _ := unstructured.NestedBool(obj.Object, "spec", "suspend"); suspended {
		fs = append(fs, finding(obj, Warning, "suspended: no pods are running"))
	}
	return fs
}
