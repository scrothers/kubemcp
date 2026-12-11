package kube

import (
	"context"
	"errors"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Selection says which objects of the targets a call applies to:
// the named ones, those matching selector, or all.
type Selection struct {
	Verb          string
	Namespace     string
	AllNamespaces bool
	Selector      string
	All           bool
}

// MaxSelected is the most objects a selector or all may pick at once.
const MaxSelected = 1000

// Select expands targets into one query per object, listing when
// a selector or all is given, after checking each kind supports verb.
func Select(ctx context.Context, b *Backend, targets []Target, sel Selection) ([]Query, error) {
	var qs []Query
	for _, t := range targets {
		if !t.Kind.Supports(sel.Verb) {
			return nil, fmt.Errorf("%s does not support %s", t.Kind.Resource, sel.Verb)
		}
		base := Query{Backend: b, Kind: t.Kind, Namespace: NamespaceFor(b, t.Kind, sel.Namespace, sel.AllNamespaces && len(t.Names) == 0)}
		switch {
		case len(t.Names) > 0 && (sel.Selector != "" || sel.All):
			return nil, errors.New("names cannot be combined with selector or all")
		case len(t.Names) > 0:
			qs = append(qs, t.Queries(base)...)
		case sel.Selector == "" && !sel.All:
			return nil, fmt.Errorf("%w: name the %s to %s, or pass selector or all", ErrArgs, t.Kind.Resource, sel.Verb)
		default:
			base.LabelSelector = sel.Selector
			items, more, err := ListAll(ctx, base.Client(), metav1.ListOptions{LabelSelector: sel.Selector}, MaxSelected)
			if err != nil {
				return nil, base.WrapErr(err)
			}
			if more {
				return nil, fmt.Errorf("%w: more than %d %s match; narrow the selector or namespace and repeat", ErrArgs, MaxSelected, t.Kind.Resource)
			}
			for _, item := range items {
				q := base
				q.Namespace, q.Name = item.GetNamespace(), item.GetName()
				qs = append(qs, q)
			}
		}
	}
	return qs, nil
}
