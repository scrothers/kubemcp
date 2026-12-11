package kube

import (
	"context"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
)

// Page is how many objects ListAll asks for per request.
const Page = 500

// ListAll lists through every page of ri, up to limit objects. It reports
// whether more were left on the server. opts.Limit and opts.Continue are
// set per page. A limit below 1 counts as 1, never as unlimited.
func ListAll(ctx context.Context, ri dynamic.ResourceInterface, opts metav1.ListOptions, limit int) ([]unstructured.Unstructured, bool, error) {
	limit = max(limit, 1)
	var items []unstructured.Unstructured
	for {
		opts.Limit = int64(min(Page, limit-len(items)))
		list, err := ri.List(ctx, opts)
		if err != nil {
			return nil, false, err
		}
		items = append(items, list.Items...)
		opts.Continue = list.GetContinue()
		if opts.Continue == "" {
			return items, false, nil
		}
		if len(items) >= limit {
			return items, true, nil
		}
	}
}
