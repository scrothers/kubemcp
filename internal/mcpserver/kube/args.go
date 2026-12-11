package kube

import (
	"errors"
	"fmt"
	"strings"

	"github.com/scrothers/kubemcp/internal/registry"
)

// ErrArgs reports malformed kubectl-style resource arguments.
var ErrArgs = errors.New("invalid resource arguments")

// ResourceRef is one resource type and the names requested of it. No names
// means every object the other filters select.
type ResourceRef struct {
	Kind  string
	Names []string
}

// ParseResources parses kubectl's resource argument forms:
//
//	pods                 every pod
//	pods web-1 web-2     named pods
//	pods,services        every pod and service
//	pod/web-1 svc/web    TYPE/NAME pairs
//
// Refs for the same type are merged, keeping first-seen order.
func ParseResources(arg string) ([]ResourceRef, error) {
	tokens := strings.Fields(arg)
	if len(tokens) == 0 {
		return nil, fmt.Errorf("%w: resource is required, e.g. pods, deploy/web, pods,svc", ErrArgs)
	}

	slashes := 0
	for _, t := range tokens {
		if strings.Contains(t, "/") {
			slashes++
		}
	}
	switch {
	case slashes == len(tokens):
		return parseSlashForm(tokens)
	case slashes > 0:
		return nil, fmt.Errorf("%w: use either TYPE NAME... or TYPE/NAME..., not both", ErrArgs)
	}

	types := strings.Split(tokens[0], ",")
	var names []string
	if len(tokens) > 1 {
		names = tokens[1:]
	}
	if len(types) > 1 && len(names) > 0 {
		return nil, fmt.Errorf("%w: names need a single resource type; use TYPE/NAME pairs for several types", ErrArgs)
	}
	refs := make([]ResourceRef, 0, len(types))
	for _, t := range types {
		if t == "" {
			return nil, fmt.Errorf("%w: empty resource type in %q", ErrArgs, tokens[0])
		}
		refs = mergeRef(refs, t, names...)
	}
	return refs, nil
}

func parseSlashForm(tokens []string) ([]ResourceRef, error) {
	var refs []ResourceRef
	for _, t := range tokens {
		kind, name, _ := strings.Cut(t, "/")
		if kind == "" || name == "" || strings.Contains(name, "/") {
			return nil, fmt.Errorf("%w: %q is not TYPE/NAME", ErrArgs, t)
		}
		refs = mergeRef(refs, kind, name)
	}
	return refs, nil
}

func mergeRef(refs []ResourceRef, kind string, names ...string) []ResourceRef {
	for i := range refs {
		if refs[i].Kind == kind {
			refs[i].Names = append(refs[i].Names, names...)
			return refs
		}
	}
	return append(refs, ResourceRef{Kind: kind, Names: names})
}

// KindRef is kubectl's TYPE prefix for an object: "pod", "deployment.apps".
func KindRef(k registry.Kind) string {
	ref := strings.ToLower(k.GVK.Kind)
	if k.GVK.Group != "" {
		ref += "." + k.GVK.Group
	}
	return ref
}
