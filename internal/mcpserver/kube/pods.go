package kube

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/registry"
)

// DefaultTailLines is how many log lines are read when a call sets none.
const DefaultTailLines = 200

// listedNames caps the objects ListNames lists.
const listedNames = 500

// PodsGVR is the core pods resource.
var PodsGVR = schema.GroupVersionResource{Version: "v1", Resource: "pods"}

// ServedPods returns the pods kind, or an error if the backend doesn't
// serve it yet.
func ServedPods(b *Backend) (registry.Kind, error) {
	k, ok := b.Catalog.Snapshot().Lookup(PodsGVR)
	if !ok {
		return registry.Kind{}, fmt.Errorf("context %q: pods are not served (yet)", b.Name)
	}
	return k, nil
}

// WorkloadSelector reads the pod selector of a workload: spec.selector as
// a LabelSelector (Deployment, StatefulSet, Job...) or a plain label map
// (Service, ReplicationController).
func WorkloadSelector(obj *unstructured.Unstructured) (string, error) {
	if ml, found, _ := unstructured.NestedStringMap(obj.Object, "spec", "selector", "matchLabels"); found && len(ml) > 0 {
		return labels.SelectorFromSet(ml).String(), nil
	}
	if m, found, _ := unstructured.NestedStringMap(obj.Object, "spec", "selector"); found && len(m) > 0 {
		return labels.SelectorFromSet(m).String(), nil
	}
	return "", errors.New("has no pod selector (spec.selector.matchLabels); use selector to pick pods")
}

// ContainerNames lists a pod's init and regular containers.
func ContainerNames(pod *unstructured.Unstructured) []string {
	return containerNames(pod, "initContainers", "containers")
}

// EphemeralContainerNames lists a pod's ephemeral (debug) containers.
func EphemeralContainerNames(pod *unstructured.Unstructured) []string {
	return containerNames(pod, "ephemeralContainers")
}

func containerNames(pod *unstructured.Unstructured, fields ...string) []string {
	var names []string
	for _, field := range fields {
		cs, _, _ := unstructured.NestedSlice(pod.Object, "spec", field)
		for _, c := range cs {
			if m, ok := c.(map[string]any); ok {
				if n, _ := m["name"].(string); n != "" {
					names = append(names, n)
				}
			}
		}
	}
	return names
}

// ListNames lists the names of up to 500 objects of a resource, for
// completion. Errors yield no names.
func ListNames(ctx context.Context, b *Backend, gvr schema.GroupVersionResource, namespace string) []string {
	list, err := Query{Backend: b, Kind: registry.Kind{GVK: gvr.GroupVersion().WithKind(""), Resource: gvr.Resource}, Namespace: namespace}.
		Client().List(ctx, metav1.ListOptions{Limit: listedNames})
	if err != nil {
		return nil
	}
	names := make([]string, 0, len(list.Items))
	for _, it := range list.Items {
		names = append(names, it.GetName())
	}
	return names
}

// defaultContainer is the annotation naming the container kubectl picks
// when a pod has several.
const defaultContainer = "kubectl.kubernetes.io/default-container"

// PodFor resolves a pod name, pod/NAME, or TYPE/NAME of a workload to one
// pod, as kubectl logs and exec do, with a note when a workload had several.
func (c *Clusters) PodFor(ctx context.Context, b *Backend, podKind registry.Kind, ns, resource string) (*unstructured.Unstructured, string, error) {
	kindName, name, slash := strings.Cut(resource, "/")
	if !slash {
		kindName, name = "pod", resource
	}
	_, k, err := c.Resolve(ctx, b.Name, kindName)
	if err != nil {
		return nil, "", err
	}
	obj, err := Query{Backend: b, Kind: k, Namespace: NamespaceFor(b, k, ns, false), Name: name}.Get(ctx)
	if err != nil {
		return nil, "", err
	}
	if k.GVR() == PodsGVR {
		return obj, "", nil
	}

	sel, err := WorkloadSelector(obj)
	if err != nil {
		return nil, "", fmt.Errorf("%s/%s: %w", KindRef(k), name, err)
	}
	pods, err := ListPods(ctx, b, podKind, ns, sel)
	if err != nil {
		return nil, "", err
	}
	if len(pods) == 0 {
		return nil, "", fmt.Errorf("%s/%s has no pods", KindRef(k), name)
	}
	// Like kubectl: active pods before finished or terminating ones, ready
	// before not ready, then by name.
	slices.SortStableFunc(pods, func(a, b unstructured.Unstructured) int {
		if c := cmp.Compare(podRank(&a), podRank(&b)); c != 0 {
			return c
		}
		return strings.Compare(a.GetName(), b.GetName())
	})
	note := ""
	if len(pods) > 1 {
		note = fmt.Sprintf("Found %d pods, using pod/%s\n", len(pods), pods[0].GetName())
	}
	return &pods[0], note, nil
}

// podRank orders pods for PodFor: 0 ready, 1 active but not ready, 2
// finished or terminating.
func podRank(p *unstructured.Unstructured) int {
	phase, _, _ := unstructured.NestedString(p.Object, "status", "phase")
	if p.GetDeletionTimestamp() != nil || phase == "Succeeded" || phase == "Failed" {
		return 2
	}
	conds, _, _ := unstructured.NestedSlice(p.Object, "status", "conditions")
	for _, c := range conds {
		if m, ok := c.(map[string]any); ok && m["type"] == "Ready" && m["status"] == "True" {
			return 0
		}
	}
	return 1
}

// ListPods lists the pods a selector matches, sorted by name.
func ListPods(ctx context.Context, b *Backend, podKind registry.Kind, ns, selector string) ([]unstructured.Unstructured, error) {
	list, err := Query{Backend: b, Kind: podKind, Namespace: ns, LabelSelector: selector}.List(ctx)
	if err != nil {
		return nil, err
	}
	pods := list.Items
	slices.SortFunc(pods, func(a, b unstructured.Unstructured) int { return strings.Compare(a.GetName(), b.GetName()) })
	return pods, nil
}

// LogStream is one container's log to read.
type LogStream struct{ Pod, Container string }

// LogStreams picks the containers to read, following kubectl: an explicit
// container, all of them, the only one, or the default-container
// annotation.
func LogStreams(pods []unstructured.Unstructured, container string, all bool) ([]LogStream, error) {
	var streams []LogStream
	for _, p := range pods {
		names := ContainerNames(&p)
		switch {
		case container != "":
			if !slices.Contains(names, container) && !slices.Contains(EphemeralContainerNames(&p), container) {
				return nil, fmt.Errorf("container %q not found in pod %s; choose one of %v", container, p.GetName(), append(names, EphemeralContainerNames(&p)...))
			}
			streams = append(streams, LogStream{p.GetName(), container})
		case all:
			for _, c := range names {
				streams = append(streams, LogStream{p.GetName(), c})
			}
		case len(names) == 1:
			streams = append(streams, LogStream{p.GetName(), names[0]})
		case p.GetAnnotations()[defaultContainer] != "":
			streams = append(streams, LogStream{p.GetName(), p.GetAnnotations()[defaultContainer]})
		default:
			return nil, fmt.Errorf("pod %s has several containers; set container to one of %v or allContainers", p.GetName(), names)
		}
	}
	return streams, nil
}
