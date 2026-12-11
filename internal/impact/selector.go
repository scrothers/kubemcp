package impact

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
)

// Selectors are the objects of one namespace whose selectors pick pods.
type Selectors struct {
	Services        []*unstructured.Unstructured
	NetworkPolicies []*unstructured.Unstructured
	PDBs            []*unstructured.Unstructured
	// Owners are the workloads whose spec.selector adopts pods. Leave it
	// empty for a pod template: the API server already requires a
	// workload's template to match its own selector.
	Owners []*unstructured.Unstructured
}

// LabelChange reports which selectors stop or start picking a pod (or the
// pods of a template) when its labels change from oldLabels to newLabels.
// subject says what is relabeled, such as "pod web-1".
func LabelChange(subject string, oldLabels, newLabels map[string]string, s Selectors) []Finding {
	var out []Finding
	was, now := labels.Set(oldLabels), labels.Set(newLabels)
	for _, svc := range s.Services {
		// A Service's selector is a plain map; one without a selector
		// selects nothing.
		sel, _, _ := unstructured.NestedStringMap(svc.Object, "spec", "selector")
		if len(sel) == 0 {
			continue
		}
		out = appendMove(out, labels.SelectorFromSet(sel), was, now,
			Finding{Warn, fmt.Sprintf("%s: leaves Service %s and stops receiving its traffic", subject, clean(svc.GetName()))},
			Finding{Info, fmt.Sprintf("%s: joins Service %s and starts receiving its traffic", subject, clean(svc.GetName()))})
	}
	for _, np := range s.NetworkPolicies {
		out = appendMove(out, selectorAt(np, "spec", "podSelector"), was, now,
			Finding{Warn, fmt.Sprintf("%s: leaves NetworkPolicy %s, whose rules stop applying", subject, clean(np.GetName()))},
			Finding{Info, fmt.Sprintf("%s: joins NetworkPolicy %s, whose rules start applying", subject, clean(np.GetName()))})
	}
	for _, pdb := range s.PDBs {
		out = appendMove(out, selectorAt(pdb, "spec", "selector"), was, now,
			Finding{Warn, fmt.Sprintf("%s: leaves PodDisruptionBudget %s", subject, clean(pdb.GetName()))},
			Finding{Info, fmt.Sprintf("%s: joins PodDisruptionBudget %s", subject, clean(pdb.GetName()))})
	}
	for _, owner := range s.Owners {
		out = appendMove(out, selectorAt(owner, "spec", "selector"), was, now,
			Finding{Risk, fmt.Sprintf("%s: no longer matches the selector of %s, so the controller releases it and starts a replacement", subject, ref(owner))},
			Finding{Info, fmt.Sprintf("%s: starts matching the selector of %s, which may adopt it", subject, ref(owner))})
	}
	return out
}

// appendMove adds lost when sel matched the old labels but not the new, and
// gained for the reverse.
func appendMove(out []Finding, sel labels.Selector, was, now labels.Set, lost, gained Finding) []Finding {
	switch before, after := sel.Matches(was), sel.Matches(now); {
	case before && !after:
		return append(out, lost)
	case !before && after:
		return append(out, gained)
	}
	return out
}

// ServiceSelector reports how a Service's selector change moves its
// endpoints: how many of pods it matched before and after. before is the
// live Service and after the result of the write. pods are the pods of the
// Service's namespace.
func ServiceSelector(before, after *unstructured.Unstructured, pods []*unstructured.Unstructured) []Finding {
	if before == nil || after == nil {
		return nil
	}
	old, _, _ := unstructured.NestedStringMap(before.Object, "spec", "selector")
	cur, _, _ := unstructured.NestedStringMap(after.Object, "spec", "selector")
	if equalMaps(old, cur) {
		return nil
	}
	was, now := countMatching(old, pods), countMatching(cur, pods)
	name := clean(after.GetName())
	switch {
	case len(cur) == 0:
		return []Finding{{Risk, fmt.Sprintf("Service %s has no selector after this change: it no longer selects pods (it matched %d)", name, was)}}
	case now == 0:
		return []Finding{{Risk, fmt.Sprintf("Service %s selector matches no pods after this change (it matched %d): it will have no endpoints", name, was)}}
	}
	return []Finding{{Info, fmt.Sprintf("Service %s selector change: matches %d pod(s) instead of %d", name, now, was)}}
}

func countMatching(selector map[string]string, pods []*unstructured.Unstructured) int {
	if len(selector) == 0 {
		return 0
	}
	sel := labels.SelectorFromSet(selector)
	n := 0
	for _, p := range pods {
		if sel.Matches(labels.Set(p.GetLabels())) {
			n++
		}
	}
	return n
}

func equalMaps(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}
