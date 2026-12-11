package health

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// desired is a workload's wanted replica count; an unset spec.replicas is 1.
func desired(obj *unstructured.Unstructured) int64 {
	if n, found, _ := unstructured.NestedInt64(obj.Object, "spec", "replicas"); found {
		return n
	}
	return 1
}

// checkWorkload compares a workload's ready and updated counts with what
// it wants.
func checkWorkload(obj *unstructured.Unstructured) []Finding {
	var fs []Finding
	if paused, _, _ := unstructured.NestedBool(obj.Object, "spec", "paused"); paused {
		fs = append(fs, finding(obj, Warning, "rollout is paused: spec changes are not rolled out"))
	}
	var want, ready, updated int64
	switch obj.GetKind() {
	case "DaemonSet":
		want = intAt(obj, "status", "desiredNumberScheduled")
		ready = intAt(obj, "status", "numberReady")
		updated = intAt(obj, "status", "updatedNumberScheduled")
	case "ReplicaSet":
		if controllerOwned(obj) {
			return fs // the owning workload reports the counts
		}
		want, ready, updated = desired(obj), intAt(obj, "status", "readyReplicas"), intAt(obj, "status", "replicas")
	default:
		want, ready, updated = desired(obj), intAt(obj, "status", "readyReplicas"), intAt(obj, "status", "updatedReplicas")
	}
	if want == 0 {
		return fs
	}
	switch {
	case ready == 0:
		fs = append(fs, finding(obj, Blocker, fmt.Sprintf("no replicas are ready (0/%d)", want)))
	case ready < want:
		fs = append(fs, finding(obj, Degraded, fmt.Sprintf("only %d/%d replicas are ready", ready, want)))
	}
	if updated < want {
		fs = append(fs, finding(obj, Warning, fmt.Sprintf("rollout incomplete: %d/%d replicas are updated", updated, want)))
	}
	return fs
}

func controllerOwned(obj *unstructured.Unstructured) bool {
	for _, r := range obj.GetOwnerReferences() {
		if r.Controller != nil && *r.Controller {
			return true
		}
	}
	return false
}
