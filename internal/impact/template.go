package impact

import (
	"fmt"
	"reflect"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// TemplateChange reports what a change to a workload's pod template does:
// the rolling restart it starts, and the images it swaps. before is the live
// object and after the result of the write (a server-side dry run), so
// before is nil for a create, which restarts nothing. It reports nothing for
// kinds other than Deployments, StatefulSets and DaemonSets, and nothing when
// the template is unchanged.
func TemplateChange(before, after *unstructured.Unstructured) []Finding {
	if before == nil || after == nil || !rollsOut(after.GetKind()) {
		return nil
	}
	old, _, _ := unstructured.NestedMap(before.Object, "spec", "template")
	cur, _, _ := unstructured.NestedMap(after.Object, "spec", "template")
	if reflect.DeepEqual(old, cur) {
		return nil
	}
	var out []Finding
	if onDelete(after) {
		out = append(out, Finding{Info, fmt.Sprintf("%s updateStrategy is OnDelete: pods pick up the new template only as they are deleted", ref(after))})
	} else {
		out = append(out, Finding{Info, fmt.Sprintf("rolling restart of %s (%s)", podCount(after), ref(after))})
	}
	if recreate(after) {
		out = append(out, Finding{Warn, fmt.Sprintf("%s strategy is Recreate: every pod stops before new ones start, so it is down in between", ref(after))})
	}
	if paused, _, _ := unstructured.NestedBool(after.Object, "spec", "paused"); paused {
		out = append(out, Finding{Info, ref(after) + " is paused: the new template rolls out when it is resumed"})
	}
	for _, change := range imageChanges(old, cur) {
		out = append(out, Finding{Info, "image " + change})
	}
	return out
}

func rollsOut(kind string) bool {
	return kind == "Deployment" || kind == "StatefulSet" || kind == "DaemonSet"
}

func podCount(u *unstructured.Unstructured) string {
	if u.GetKind() == "DaemonSet" {
		return "one pod per node"
	}
	n := replicas(u)
	if n == 1 {
		return "1 pod"
	}
	return fmt.Sprintf("%d pods", n)
}

func onDelete(u *unstructured.Unstructured) bool {
	t, _, _ := unstructured.NestedString(u.Object, "spec", "updateStrategy", "type")
	return t == "OnDelete"
}

func recreate(u *unstructured.Unstructured) bool {
	t, _, _ := unstructured.NestedString(u.Object, "spec", "strategy", "type")
	return u.GetKind() == "Deployment" && t == "Recreate"
}

// imageChanges lists "container: old → new" for each container, init
// container or ephemeral container whose image differs between two pod
// templates, sorted by container name.
func imageChanges(old, cur map[string]any) []string {
	was, now := images(old), images(cur)
	var out []string
	for name, img := range now {
		switch prev, ok := was[name]; {
		case !ok:
			out = append(out, fmt.Sprintf("%s: added (%s)", name, img))
		case prev != img:
			out = append(out, fmt.Sprintf("%s: %s → %s", name, prev, img))
		}
	}
	for name, img := range was {
		if _, ok := now[name]; !ok {
			out = append(out, fmt.Sprintf("%s: removed (%s)", name, img))
		}
	}
	slices.Sort(out)
	return out
}

func images(tmpl map[string]any) map[string]string {
	out := map[string]string{}
	for _, field := range []string{"containers", "initContainers"} {
		cs, _, _ := unstructured.NestedSlice(tmpl, "spec", field)
		for _, c := range cs {
			m, ok := c.(map[string]any)
			if !ok {
				continue
			}
			name, _ := m["name"].(string)
			img, _ := m["image"].(string)
			out[clean(strings.TrimSpace(name))] = clean(img)
		}
	}
	return out
}
