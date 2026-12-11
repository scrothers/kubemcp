package impact

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// Cordon reports what cordoning or uncordoning a node does, given the pods
// on it. A cordon leaves running pods alone, including DaemonSet pods, and
// only keeps new ones away.
func Cordon(node string, unschedulable bool, pods []*unstructured.Unstructured) []Finding {
	node = clean(node)
	if !unschedulable {
		return []Finding{{Info, fmt.Sprintf("node %s accepts new pods again", node)}}
	}
	running, daemons := 0, 0
	for _, p := range pods {
		if phase, _, _ := unstructured.NestedString(p.Object, "status", "phase"); phase == "Succeeded" || phase == "Failed" {
			continue
		}
		running++
		for _, o := range p.GetOwnerReferences() {
			if o.Kind == "DaemonSet" {
				daemons++
				break
			}
		}
	}
	return []Finding{{Info, fmt.Sprintf("node %s stops taking new pods; its %d pod(s) keep running (%d from DaemonSets)", node, running, daemons)}}
}
