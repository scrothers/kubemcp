package health

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// eventSeverity is how serious each event-only problem is. These are
// reasons that no object field reports, or reports less clearly.
var eventSeverity = map[string]Severity{
	"FailedScheduling":       Blocker,
	"FailedMount":            Blocker,
	"FailedAttachVolume":     Blocker,
	"FailedCreatePodSandBox": Blocker,
	"ProvisioningFailed":     Blocker,
	"FailedCreate":           Degraded,
	"Evicted":                Degraded,
}

// checkEvents turns Warning events into findings for the reasons in
// eventSeverity, one per reason with the newest message. Reasons that the
// object's own findings already explain are skipped, and so are all events
// of an object that looks healthy now, since they are history.
func checkEvents(obj *unstructured.Unstructured, events []unstructured.Unstructured, own []Finding, now time.Time) []Finding {
	if healthy(obj) {
		return nil
	}
	type tally struct {
		count int64
		last  unstructured.Unstructured
	}
	byReason := map[string]*tally{}
	for _, e := range events {
		if typ, _, _ := unstructured.NestedString(e.Object, "type"); typ != "Warning" {
			continue
		}
		reason, _, _ := unstructured.NestedString(e.Object, "reason")
		if _, ok := eventSeverity[reason]; !ok {
			continue
		}
		t := byReason[reason]
		if t == nil {
			t = &tally{last: e}
			byReason[reason] = t
		}
		n, _, _ := unstructured.NestedInt64(e.Object, "count")
		t.count += max(n, 1)
		if eventTime(e).After(eventTime(t.last)) {
			t.last = e
		}
	}
	reasons := make([]string, 0, len(byReason))
	for r := range byReason {
		reasons = append(reasons, r)
	}
	slices.Sort(reasons)
	var fs []Finding
	for _, reason := range reasons {
		if reason == "FailedScheduling" && slices.ContainsFunc(own, func(f Finding) bool { return strings.HasPrefix(f.Summary, "pod can't be scheduled") }) {
			continue
		}
		t := byReason[reason]
		msg, _, _ := unstructured.NestedString(t.last.Object, "message")
		f := finding(obj, eventSeverity[reason], reason+": "+msg)
		if t.count > 1 {
			f.Evidence = append(f.Evidence, fmt.Sprintf("seen %d times, last %s ago", t.count, ago(now.Sub(eventTime(t.last)))))
		}
		fs = append(fs, f)
	}
	return fs
}

// healthy reports whether an object is in a state where its old warning
// events no longer describe a live problem.
func healthy(obj *unstructured.Unstructured) bool {
	switch obj.GetKind() {
	case "Pod":
		c, ok := conditionOf(obj, "Ready")
		return ok && c.Status == "True"
	case "PersistentVolumeClaim":
		return strAt(obj, "status", "phase") == "Bound"
	case "Deployment", "StatefulSet", "ReplicaSet":
		return intAt(obj, "status", "readyReplicas") >= desired(obj)
	case "DaemonSet":
		return intAt(obj, "status", "numberReady") >= intAt(obj, "status", "desiredNumberScheduled")
	}
	return false
}
