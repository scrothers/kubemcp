package registry

import (
	"slices"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// Source records where a kind comes from.
type Source int

// Kind sources.
const (
	SourceBuiltin    Source = iota // compiled into kube-apiserver
	SourceCRD                      // a CustomResourceDefinition
	SourceAggregated               // an aggregated APIService backed by another server
)

// String returns the lowercase source name.
func (s Source) String() string {
	switch s {
	case SourceCRD:
		return "crd"
	case SourceAggregated:
		return "aggregated"
	default:
		return "builtin"
	}
}

// Kind is one served group/version/resource and what is known about it.
type Kind struct {
	GVK          schema.GroupVersionKind
	Resource     string // lowercase plural, e.g. "certificates"
	Singular     string
	Namespaced   bool
	Verbs        []string
	ShortNames   []string
	Categories   []string
	Subresources []string // e.g. "status", "scale", "log"
	Preferred    bool     // the version is the group's preferred version
	Source       Source

	// PrinterColumns are the CRD's additionalPrinterColumns names for this
	// version. Empty for built-in and aggregated kinds.
	PrinterColumns []string
	// SpecFields are the top-level fields of .spec from the CRD schema.
	// Empty for built-in and aggregated kinds.
	SpecFields []string
}

// GVR returns the kind's group/version/resource.
func (k Kind) GVR() schema.GroupVersionResource {
	return k.GVK.GroupVersion().WithResource(k.Resource)
}

// Key uniquely identifies the kind within a snapshot.
func (k Kind) Key() string {
	return k.GVK.Group + "/" + k.GVK.Version + "/" + k.Resource
}

// Supports reports whether the kind supports a verb such as "list".
func (k Kind) Supports(verb string) bool {
	return slices.Contains(k.Verbs, verb)
}

// GroupDisplay returns the group name, or "core" for the legacy core group.
func (k Kind) GroupDisplay() string {
	if k.GVK.Group == "" {
		return "core"
	}
	return k.GVK.Group
}

// equal reports whether two kinds are indistinguishable.
func (k Kind) equal(o Kind) bool {
	return k.GVK == o.GVK &&
		k.Resource == o.Resource &&
		k.Singular == o.Singular &&
		k.Namespaced == o.Namespaced &&
		k.Preferred == o.Preferred &&
		k.Source == o.Source &&
		slices.Equal(k.Verbs, o.Verbs) &&
		slices.Equal(k.ShortNames, o.ShortNames) &&
		slices.Equal(k.Categories, o.Categories) &&
		slices.Equal(k.Subresources, o.Subresources) &&
		slices.Equal(k.PrinterColumns, o.PrinterColumns) &&
		slices.Equal(k.SpecFields, o.SpecFields)
}
