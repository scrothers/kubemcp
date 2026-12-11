package impact

import (
	"fmt"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// DeleteCascade reports what deleting obj takes with it: the pods of a
// workload (counted from its spec, not from live pods), everything in a
// namespace, every custom resource of a CRD. orphan says the dependents are
// left behind instead (--cascade=orphan).
func DeleteCascade(obj *unstructured.Unstructured, orphan bool) []Finding {
	switch obj.GetKind() {
	case "Namespace":
		return []Finding{{Risk, "deleting " + ref(obj) + " deletes every object in it, including volume claims and secrets"}}
	case "CustomResourceDefinition":
		kind, _, _ := unstructured.NestedString(obj.Object, "spec", "names", "kind")
		group, _, _ := unstructured.NestedString(obj.Object, "spec", "group")
		return []Finding{{Risk, fmt.Sprintf("deleting the CRD deletes every %s.%s object in the cluster", clean(kind), clean(group))}}
	case "Pod":
		return podDelete(obj)
	case "Deployment", "ReplicaSet", "StatefulSet", "DaemonSet", "Job", "CronJob":
		return workloadDelete(obj, orphan)
	}
	return nil
}

func podDelete(pod *unstructured.Unstructured) []Finding {
	for _, o := range pod.GetOwnerReferences() {
		if o.Controller != nil && *o.Controller {
			return []Finding{{Info, fmt.Sprintf("%s manages this pod and will create a replacement", clean(o.Kind+" "+o.Name))}}
		}
	}
	return []Finding{{Warn, ref(pod) + " has no controller: nothing recreates it"}}
}

func workloadDelete(w *unstructured.Unstructured, orphan bool) []Finding {
	if orphan {
		return []Finding{{Warn, "cascade=orphan leaves the dependents of " + ref(w) + " running with no controller"}}
	}
	var what string
	switch w.GetKind() {
	case "Deployment":
		what = fmt.Sprintf("its ReplicaSets and %d pod(s)", replicas(w))
	case "ReplicaSet":
		what = fmt.Sprintf("its %d pod(s)", replicas(w))
	case "StatefulSet":
		what = fmt.Sprintf("its %d pod(s); the PersistentVolumeClaims it created are kept", replicas(w))
	case "DaemonSet":
		n, _, _ := unstructured.NestedInt64(w.Object, "status", "desiredNumberScheduled")
		what = fmt.Sprintf("its %d pod(s), one per node", n)
	case "CronJob":
		what = "its Jobs and their pods"
	default:
		what = "its pods"
	}
	return []Finding{{Warn, fmt.Sprintf("deleting %s also deletes %s", ref(w), what)}}
}

// PVCReclaim reports what deleting a PersistentVolumeClaim does to its
// volume, from the bound PersistentVolume's reclaim policy. pv is nil when
// the claim isn't bound or the volume couldn't be read.
func PVCReclaim(pvc, pv *unstructured.Unstructured) []Finding {
	if pv == nil {
		return []Finding{{Info, ref(pvc) + " is not bound to a volume, or the volume could not be read: its reclaim policy is unknown"}}
	}
	policy, _, _ := unstructured.NestedString(pv.Object, "spec", "persistentVolumeReclaimPolicy")
	switch policy {
	case "Delete":
		return []Finding{{Risk, fmt.Sprintf("PersistentVolume %s has reclaimPolicy Delete: the volume and its data are destroyed with the claim", clean(pv.GetName()))}}
	case "Retain":
		return []Finding{{Info, fmt.Sprintf("PersistentVolume %s has reclaimPolicy Retain: the data is kept, and the volume needs manual cleanup", clean(pv.GetName()))}}
	case "Recycle":
		return []Finding{{Warn, fmt.Sprintf("PersistentVolume %s has reclaimPolicy Recycle: the data is scrubbed", clean(pv.GetName()))}}
	}
	return nil
}

// IngressBackends reports the Ingresses that route to a Service, which stop
// working when it is deleted. ingresses are those of the Service's
// namespace.
func IngressBackends(svc *unstructured.Unstructured, ingresses []*unstructured.Unstructured) []Finding {
	var out []Finding
	for _, ing := range ingresses {
		if ing.GetNamespace() == svc.GetNamespace() && routesTo(ing, svc.GetName()) {
			out = append(out, Finding{Risk, fmt.Sprintf("Ingress %s routes to Service %s: those requests fail once it is gone", clean(ing.GetName()), clean(svc.GetName()))})
		}
	}
	return out
}

// routesTo reports whether any backend of the Ingress is the Service.
func routesTo(ing *unstructured.Unstructured, service string) bool {
	if name, _, _ := unstructured.NestedString(ing.Object, "spec", "defaultBackend", "service", "name"); name == service {
		return true
	}
	rules, _, _ := unstructured.NestedSlice(ing.Object, "spec", "rules")
	for _, r := range rules {
		rule, _ := r.(map[string]any)
		paths, _, _ := unstructured.NestedSlice(rule, "http", "paths")
		for _, p := range paths {
			path, _ := p.(map[string]any)
			if name, _, _ := unstructured.NestedString(path, "backend", "service", "name"); name == service {
				return true
			}
		}
	}
	return false
}
