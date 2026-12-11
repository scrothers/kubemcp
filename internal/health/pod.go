package health

import (
	"cmp"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// waitingBlockers are the waiting reasons that stop a container starting.
var waitingBlockers = map[string]bool{
	"CrashLoopBackOff":           true,
	"ImagePullBackOff":           true,
	"ErrImagePull":               true,
	"ErrImageNeverPull":          true,
	"InvalidImageName":           true,
	"CreateContainerConfigError": true,
	"CreateContainerError":       true,
	"RunContainerError":          true,
}

// Recent restarts and slow init containers matter only within these
// windows.
const (
	recentRestart = time.Hour
	slowInit      = 2 * time.Minute
)

// checkPod reports what is wrong with a Pod's scheduling, containers and
// readiness.
func checkPod(pod *unstructured.Unstructured, events []unstructured.Unstructured, now time.Time) []Finding {
	var fs []Finding
	phase := strAt(pod, "status", "phase")
	if phase == "Failed" {
		fs = append(fs, finding(pod, Degraded, "pod failed: "+cmp.Or(strAt(pod, "status", "reason"), "Failed"), strAt(pod, "status", "message")))
	}
	if c, ok := conditionOf(pod, "PodScheduled"); ok && c.Status == "False" {
		fs = append(fs, finding(pod, Blocker, "pod can't be scheduled ("+cmp.Or(c.Reason, "Unschedulable")+")", c.Message))
	}
	stuck := false
	for _, init := range []bool{true, false} {
		key := "containerStatuses"
		if init {
			key = "initContainerStatuses"
		}
		statuses, _, _ := unstructured.NestedSlice(pod.Object, "status", key)
		for _, raw := range statuses {
			cs, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			if f := checkContainer(pod, cs, init, now); f != nil {
				fs = append(fs, *f)
				stuck = true
			}
		}
	}
	if phase == "Running" && !stuck {
		fs = append(fs, checkNotReady(pod, events)...)
	}
	return fs
}

// containerCtx is one container's status with what's needed to judge it.
type containerCtx struct {
	pod      *unstructured.Unstructured
	cs       map[string]any
	name     string
	what     string // "container app" or "init container app"
	init     bool
	restarts int64
	last     *terminated
	now      time.Time
}

func (c *containerCtx) logs(previous bool) *LogWant {
	return &LogWant{Pod: c.pod.GetName(), Container: c.name, Previous: previous}
}

// checkContainer judges one container status, or returns nil if it looks fine.
func checkContainer(pod *unstructured.Unstructured, cs map[string]any, init bool, now time.Time) *Finding {
	c := &containerCtx{pod: pod, cs: cs, init: init, now: now, last: terminatedState(cs["lastState"])}
	c.name, _ = cs["name"].(string)
	c.restarts, _ = cs["restartCount"].(int64)
	c.what = "container " + c.name
	if init {
		c.what = "init container " + c.name
	}
	state, _ := cs["state"].(map[string]any)
	if w, ok := state["waiting"].(map[string]any); ok {
		return c.waiting(w)
	}
	if t := terminatedState(cs["state"]); t != nil && t.exitCode != 0 {
		// A container that has crashed before is crash-looping between
		// back-offs: that's the cause, not a partial failure.
		sev := Degraded
		if init || c.restarts > 0 || t.reason == "OOMKilled" {
			sev = Blocker
		}
		f := finding(pod, sev, fmt.Sprintf("%s exited with %s", c.what, t.describe()), t.evidence(pod, c.name, now)...)
		f.Logs = c.logs(false)
		return &f
	}
	if r, ok := state["running"].(map[string]any); ok {
		return c.running(r)
	}
	return nil
}

// waiting judges a container that is waiting to start.
func (c *containerCtx) waiting(w map[string]any) *Finding {
	reason, _ := w["reason"].(string)
	msg, _ := w["message"].(string)
	if !waitingBlockers[reason] {
		return nil
	}
	if reason != "CrashLoopBackOff" {
		f := finding(c.pod, Blocker, fmt.Sprintf("%s can't start (%s)", c.what, reason), msg)
		if img, _ := c.cs["image"].(string); img != "" && strings.Contains(reason, "Image") {
			f.Evidence = append([]string{"image " + clean(img)}, f.Evidence...)
		}
		return &f
	}
	if c.last == nil {
		f := finding(c.pod, Blocker, fmt.Sprintf("%s is crash-looping (%d restarts)", c.what, c.restarts))
		return &f
	}
	f := finding(c.pod, Blocker, fmt.Sprintf("%s keeps terminating with %s (%d restarts)", c.what, c.last.describe(), c.restarts),
		c.last.evidence(c.pod, c.name, c.now)...)
	f.Logs = c.logs(true)
	return &f
}

// running judges a container that is running now: a recent crash, or an
// init container that is taking too long.
func (c *containerCtx) running(r map[string]any) *Finding {
	if l := c.last; l != nil && c.restarts > 0 && l.finished != nil && c.now.Sub(*l.finished) < recentRestart && (l.exitCode != 0 || l.reason == "OOMKilled") {
		f := finding(c.pod, Degraded, fmt.Sprintf("%s restarted %d times, last terminated with %s", c.what, c.restarts, l.describe()), l.evidence(c.pod, c.name, c.now)...)
		f.Logs = c.logs(true)
		return &f
	}
	if started, ok := stateTime(r, "startedAt"); ok && c.init && c.now.Sub(started) > slowInit {
		f := finding(c.pod, Warning, fmt.Sprintf("%s has been running for %s and blocks the pod starting", c.what, ago(c.now.Sub(started))))
		f.Logs = c.logs(false)
		return &f
	}
	return nil
}

// terminated is a container's terminated state.
type terminated struct {
	reason   string
	exitCode int64
	message  string
	finished *time.Time
}

func terminatedState(v any) *terminated {
	m, _ := v.(map[string]any)
	t, ok := m["terminated"].(map[string]any)
	if !ok {
		return nil
	}
	out := &terminated{}
	out.reason, _ = t["reason"].(string)
	out.exitCode, _ = t["exitCode"].(int64)
	out.message, _ = t["message"].(string)
	if ts, ok := stateTime(t, "finishedAt"); ok {
		out.finished = &ts
	}
	return out
}

func stateTime(v any, key string) (time.Time, bool) {
	m, _ := v.(map[string]any)
	s, _ := m[key].(string)
	ts, err := time.Parse(time.RFC3339, s)
	return ts, err == nil
}

// describe is "OOMKilled (exit code 137)".
func (t *terminated) describe() string {
	return fmt.Sprintf("%s (exit code %d)", cmp.Or(t.reason, "Error"), t.exitCode)
}

// evidence lists facts around a termination: when it happened, its
// message, and for an OOM kill the memory limit.
func (t *terminated) evidence(pod *unstructured.Unstructured, container string, now time.Time) []string {
	var ev []string
	if t.finished != nil {
		ev = append(ev, "last terminated "+ago(now.Sub(*t.finished))+" ago")
	}
	if t.reason == "OOMKilled" || t.exitCode == 137 {
		if lim := memoryLimit(pod, container); lim != "" {
			ev = append(ev, "memory limit "+lim)
		} else {
			ev = append(ev, "no memory limit is set, so the node ran out of memory")
		}
	}
	if t.message != "" {
		ev = append(ev, t.message)
	}
	return ev
}

// memoryLimit finds a container's memory limit in the Pod spec.
func memoryLimit(pod *unstructured.Unstructured, container string) string {
	for _, key := range []string{"containers", "initContainers"} {
		list, _, _ := unstructured.NestedSlice(pod.Object, "spec", key)
		for _, raw := range list {
			c, _ := raw.(map[string]any)
			if n, _ := c["name"].(string); n != container {
				continue
			}
			lim, _, _ := unstructured.NestedString(c, "resources", "limits", "memory")
			return lim
		}
	}
	return ""
}

// checkNotReady reports a running Pod whose containers are not all ready,
// with the readiness probe failures its events show.
func checkNotReady(pod *unstructured.Unstructured, events []unstructured.Unstructured) []Finding {
	c, ok := conditionOf(pod, "Ready")
	if !ok || c.Status == "True" {
		return nil
	}
	statuses, _, _ := unstructured.NestedSlice(pod.Object, "status", "containerStatuses")
	var notReady []string
	for _, raw := range statuses {
		cs, _ := raw.(map[string]any)
		if ready, _ := cs["ready"].(bool); !ready {
			name, _ := cs["name"].(string)
			notReady = append(notReady, name)
		}
	}
	var evidence []string
	if e := latestEvent(events, "Unhealthy"); e != nil {
		evidence = append(evidence, eventLine(*e))
	}
	f := finding(pod, Degraded, "pod is running but not ready: containers not ready: "+strings.Join(notReady, ", "), evidence...)
	if len(notReady) > 0 {
		f.Logs = &LogWant{Pod: pod.GetName(), Container: notReady[0]}
	}
	return []Finding{f}
}

// latestEvent returns the newest Warning event with the given reason.
func latestEvent(events []unstructured.Unstructured, reason string) *unstructured.Unstructured {
	var best *unstructured.Unstructured
	for i := range events {
		e := &events[i]
		if r, _, _ := unstructured.NestedString(e.Object, "reason"); r != reason {
			continue
		}
		if best == nil || eventTime(*e).After(eventTime(*best)) {
			best = e
		}
	}
	return best
}

func eventTime(e unstructured.Unstructured) time.Time {
	for _, path := range [][]string{{"lastTimestamp"}, {"series", "lastObservedTime"}, {"eventTime"}} {
		if s, _, _ := unstructured.NestedString(e.Object, path...); s != "" {
			if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
				return t
			}
		}
	}
	return e.GetCreationTimestamp().Time
}

func eventLine(e unstructured.Unstructured) string {
	reason, _, _ := unstructured.NestedString(e.Object, "reason")
	msg, _, _ := unstructured.NestedString(e.Object, "message")
	return reason + ": " + msg
}
