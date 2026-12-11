package impact

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
)

// disruptionsAllowed reads a PodDisruptionBudget's status, which is absent
// until the disruption controller has computed it.
func disruptionsAllowed(pdb *unstructured.Unstructured) (int64, bool) {
	n, found, err := unstructured.NestedInt64(pdb.Object, "status", "disruptionsAllowed")
	return n, found && err == nil
}

// selectedBy counts the pods the budget covers.
func selectedBy(pdb *unstructured.Unstructured, pods []*unstructured.Unstructured) int {
	sel := selectorAt(pdb, "spec", "selector")
	n := 0
	for _, p := range pods {
		if p.GetNamespace() == pdb.GetNamespace() && sel.Matches(labels.Set(p.GetLabels())) {
			n++
		}
	}
	return n
}

// Eviction reports how PodDisruptionBudgets react when pods go away.
// With evict set, the pods leave through the Eviction API (a drain), which
// a budget with no disruptions left refuses; without it they are deleted
// directly (a pod delete, or a drain with disableEviction), which no budget
// stops. pdbs are the budgets of the pods' namespaces.
func Eviction(pdbs, pods []*unstructured.Unstructured, evict bool) []Finding {
	var out []Finding
	for _, pdb := range pdbs {
		covered := selectedBy(pdb, pods)
		allowed, known := disruptionsAllowed(pdb)
		name := pdb.GetNamespace() + "/" + clean(pdb.GetName())
		switch {
		case covered == 0:
		case !evict:
			out = append(out, Finding{Warn, fmt.Sprintf("deleting bypasses PodDisruptionBudget %s, which covers %d of these pods", name, covered)})
		case !known:
		case allowed == 0:
			out = append(out, Finding{Risk, fmt.Sprintf("PodDisruptionBudget %s allows 0 disruptions: evicting its %d pod(s) is refused until it recovers", name, covered)})
		case int64(covered) > allowed:
			out = append(out, Finding{Warn, fmt.Sprintf("PodDisruptionBudget %s allows %d disruption(s) but %d of its pods are evicted: the rest wait for replacements", name, allowed, covered)})
		}
	}
	return out
}

// ScaleChange reports what scaling a workload to replicas does, from its
// current spec.replicas, and whether a PodDisruptionBudget's minAvailable
// would sit above the new count. pdbs are the budgets of the workload's
// namespace.
func ScaleChange(workload *unstructured.Unstructured, to int64, pdbs []*unstructured.Unstructured) []Finding {
	from := replicas(workload)
	var out []Finding
	switch {
	case to == 0:
		out = append(out, Finding{Warn, fmt.Sprintf("scaling %s to 0 stops all of its %d pod(s)", ref(workload), from)})
	case to < from:
		out = append(out, Finding{Info, fmt.Sprintf("scaling %s down from %d to %d removes %d pod(s)", ref(workload), from, to, from-to)})
	case to > from:
		out = append(out, Finding{Info, fmt.Sprintf("scaling %s up from %d to %d adds %d pod(s)", ref(workload), from, to, to-from)})
	}
	tmpl := podTemplateLabels(workload)
	for _, pdb := range pdbs {
		if pdb.GetNamespace() != workload.GetNamespace() || !selectorAt(pdb, "spec", "selector").Matches(tmpl) {
			continue
		}
		if minAvail, ok, _ := unstructured.NestedInt64(pdb.Object, "spec", "minAvailable"); ok && to < minAvail {
			out = append(out, Finding{Warn, fmt.Sprintf("%d replicas is below minAvailable %d of PodDisruptionBudget %s/%s: it can never be satisfied",
				to, minAvail, pdb.GetNamespace(), clean(pdb.GetName()))})
		}
	}
	return out
}
