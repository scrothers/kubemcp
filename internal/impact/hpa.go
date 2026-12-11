package impact

import (
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// HPAOverride reports the HorizontalPodAutoscalers that manage target's
// replica count, which will override a replicas change. hpas are the
// autoscalers of target's namespace.
func HPAOverride(target *unstructured.Unstructured, hpas []*unstructured.Unstructured) []Finding {
	var out []Finding
	for _, hpa := range hpas {
		if hpa.GetNamespace() != target.GetNamespace() || !targets(hpa, target) {
			continue
		}
		minReplicas, found, _ := unstructured.NestedInt64(hpa.Object, "spec", "minReplicas")
		if !found {
			minReplicas = 1
		}
		maxReplicas, _, _ := unstructured.NestedInt64(hpa.Object, "spec", "maxReplicas")
		out = append(out, Finding{Warn, fmt.Sprintf("HorizontalPodAutoscaler %s (%d to %d replicas) manages %s and will override a replica change",
			clean(hpa.GetName()), minReplicas, maxReplicas, ref(target))})
	}
	return out
}

// targets reports whether the autoscaler's scaleTargetRef names target.
func targets(hpa, target *unstructured.Unstructured) bool {
	kind, _, _ := unstructured.NestedString(hpa.Object, "spec", "scaleTargetRef", "kind")
	name, _, _ := unstructured.NestedString(hpa.Object, "spec", "scaleTargetRef", "name")
	apiVersion, _, _ := unstructured.NestedString(hpa.Object, "spec", "scaleTargetRef", "apiVersion")
	group := schema.FromAPIVersionAndKind(apiVersion, kind).Group
	return kind == target.GetKind() && name == target.GetName() && strings.EqualFold(group, target.GroupVersionKind().Group)
}
