package manifest

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

// ErrEmpty reports a manifest with no objects.
var ErrEmpty = errors.New("manifest: no objects")

// ErrInvalid reports an object missing apiVersion, kind or metadata.name.
var ErrInvalid = errors.New("manifest: invalid object")

// Parse decodes every object in a manifest, in document order. Empty
// documents are skipped; Lists are flattened.
func Parse(s string) ([]*unstructured.Unstructured, error) {
	dec := utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(s), 4096)
	var objs []*unstructured.Unstructured
	for doc := 1; ; doc++ {
		var m map[string]any
		if err := dec.Decode(&m); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("manifest: document %d: %w", doc, err)
		}
		if len(m) == 0 {
			continue
		}
		u := &unstructured.Unstructured{Object: m}
		// A List has an items array and a kind ending in "List"; a custom
		// resource with an items field of its own is just an object.
		if u.IsList() && strings.HasSuffix(u.GetKind(), "List") && u.GetAPIVersion() != "" {
			items, err := listItems(u, doc)
			if err != nil {
				return nil, err
			}
			objs = append(objs, items...)
			continue
		}
		if err := validate(u, doc); err != nil {
			return nil, err
		}
		objs = append(objs, u)
	}
	if len(objs) == 0 {
		return nil, ErrEmpty
	}
	return objs, nil
}

func listItems(list *unstructured.Unstructured, doc int) ([]*unstructured.Unstructured, error) {
	raw, _ := list.Object["items"].([]any)
	items := make([]*unstructured.Unstructured, 0, len(raw))
	for i, r := range raw {
		m, ok := r.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%w: document %d item %d is not an object", ErrInvalid, doc, i)
		}
		u := &unstructured.Unstructured{Object: m}
		if err := validate(u, doc); err != nil {
			return nil, err
		}
		items = append(items, u)
	}
	return items, nil
}

func validate(u *unstructured.Unstructured, doc int) error {
	var missing []string
	if u.GetAPIVersion() == "" {
		missing = append(missing, "apiVersion")
	}
	if u.GetKind() == "" {
		missing = append(missing, "kind")
	}
	if u.GetName() == "" {
		missing = append(missing, "metadata.name")
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: document %d: missing %s", ErrInvalid, doc, strings.Join(missing, ", "))
	}
	return nil
}
