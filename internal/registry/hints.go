package registry

import (
	"slices"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// GVRs of the objects the registry watches to learn that discovery changed.
var (
	crdGVR        = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}
	apiServiceGVR = schema.GroupVersionResource{Group: "apiregistration.k8s.io", Version: "v1", Resource: "apiservices"}
)

// crdFacts is what one CRD object tells us.
type crdFacts struct {
	gr          schema.GroupResource
	info        CRDInfo
	established bool
	served      []string // served versions
}

// parseCRD extracts facts from an unstructured CustomResourceDefinition.
// Malformed objects yield ok == false.
func parseCRD(obj runtime.Object) (crdFacts, bool) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return crdFacts{}, false
	}
	group, _, _ := unstructured.NestedString(u.Object, "spec", "group")
	plural, _, _ := unstructured.NestedString(u.Object, "spec", "names", "plural")
	if group == "" || plural == "" {
		return crdFacts{}, false
	}
	f := crdFacts{
		gr: schema.GroupResource{Group: group, Resource: plural},
		info: CRDInfo{
			PrinterColumns: map[string][]string{},
			SpecFields:     map[string][]string{},
		},
		established: hasTrueCondition(u, "Established"),
	}

	versions, _, _ := unstructured.NestedSlice(u.Object, "spec", "versions")
	for _, raw := range versions {
		v, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		name, _, _ := unstructured.NestedString(v, "name")
		if name == "" {
			continue
		}
		if served, _, _ := unstructured.NestedBool(v, "served"); served {
			f.served = append(f.served, name)
		}
		f.info.PrinterColumns[name] = printerColumns(v)
		f.info.SpecFields[name] = specFields(v)
	}
	return f, true
}

func printerColumns(version map[string]any) []string {
	cols, _, _ := unstructured.NestedSlice(version, "additionalPrinterColumns")
	var names []string
	for _, raw := range cols {
		if c, ok := raw.(map[string]any); ok {
			if n, _, _ := unstructured.NestedString(c, "name"); n != "" {
				names = append(names, n)
			}
		}
	}
	return names
}

func specFields(version map[string]any) []string {
	props, _, _ := unstructured.NestedMap(version, "schema", "openAPIV3Schema", "properties", "spec", "properties")
	if len(props) == 0 {
		return nil
	}
	names := make([]string, 0, len(props))
	for n := range props {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

func hasTrueCondition(u *unstructured.Unstructured, condType string) bool {
	conds, _, _ := unstructured.NestedSlice(u.Object, "status", "conditions")
	for _, raw := range conds {
		c, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if c["type"] == condType && c["status"] == "True" {
			return true
		}
	}
	return false
}

// parseAPIService returns the group-version of an APIService backed by an
// external service. Local APIServices (spec.service == null) describe
// built-in or CRD groups and yield ok == false.
func parseAPIService(obj runtime.Object) (schema.GroupVersion, bool) {
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return schema.GroupVersion{}, false
	}
	svc, found, _ := unstructured.NestedMap(u.Object, "spec", "service")
	if !found || svc == nil {
		return schema.GroupVersion{}, false
	}
	group, _, _ := unstructured.NestedString(u.Object, "spec", "group")
	version, _, _ := unstructured.NestedString(u.Object, "spec", "version")
	if version == "" {
		return schema.GroupVersion{}, false
	}
	return schema.GroupVersion{Group: group, Version: version}, true
}
