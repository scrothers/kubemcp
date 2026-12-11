package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/duration"
	"k8s.io/client-go/dynamic"

	"github.com/scrothers/kubemcp/internal/registry"
)

// TableAccept asks for server-side Table rendering, falling back to the
// plain resource for servers that don't implement it (some aggregated APIs).
const TableAccept = "application/json;as=Table;v=v1;g=meta.k8s.io,application/json"

// Query is a resolved read against one backend.
type Query struct {
	Backend       *Backend
	Kind          registry.Kind
	Namespace     string // empty for cluster-scoped kinds or all namespaces
	Name          string // empty for lists
	LabelSelector string
	FieldSelector string
	Limit         int64
	Continue      string
}

// validate checks that the namespace and name are single path segments, so
// they can't climb out of their place in the request path.
func (q Query) validate() error {
	for _, f := range []struct{ what, v string }{{"namespace", q.Namespace}, {"name", q.Name}} {
		if f.v == "" {
			continue
		}
		if msgs := content.IsPathSegmentName(f.v); len(msgs) > 0 {
			return fmt.Errorf("%w: invalid %s %q: %s", ErrArgs, f.what, f.v, strings.Join(msgs, "; "))
		}
	}
	return nil
}

// Path returns the REST path for the query. It doesn't validate the
// namespace or name; Table, Get and List do.
func (q Query) Path() string {
	gv := q.Kind.GVK.GroupVersion()
	p := "/apis/" + gv.Group + "/" + gv.Version
	if gv.Group == "" {
		p = "/api/" + gv.Version
	}
	if q.Namespace != "" {
		p += "/namespaces/" + q.Namespace
	}
	p += "/" + q.Kind.Resource
	if q.Name != "" {
		p += "/" + q.Name
	}
	return p
}

// WrapErr phrases API errors the way kubectl does.
func (q Query) WrapErr(err error) error {
	if q.Name != "" && apierrors.IsNotFound(err) {
		return fmt.Errorf("%s %q not found%s", q.Kind.Resource, q.Name, InNamespace(q.Namespace))
	}
	return fmt.Errorf("%s: %w", q.Kind.Resource, q.Backend.Explain(err))
}

// InNamespace phrases a namespace for messages: " in namespace NS", or
// nothing for cluster-scoped objects.
func InNamespace(ns string) string {
	if ns == "" {
		return ""
	}
	return " in namespace " + ns
}

// Table fetches the query as a server-side Table. A list is unbounded when
// Limit is 0, so callers set it; every caller in kubemcp does. A non-empty
// Table.Continue means more objects remain.
func (q Query) Table(ctx context.Context, now time.Time) (*metav1.Table, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	req := q.Backend.REST.Get().AbsPath(q.Path()).
		SetHeader("Accept", TableAccept).
		Param("includeObject", "Metadata")
	if q.Name == "" {
		if q.LabelSelector != "" {
			req = req.Param("labelSelector", q.LabelSelector)
		}
		if q.FieldSelector != "" {
			req = req.Param("fieldSelector", q.FieldSelector)
		}
		if q.Limit > 0 {
			req = req.Param("limit", strconv.FormatInt(q.Limit, 10))
		}
		if q.Continue != "" {
			req = req.Param("continue", q.Continue)
		}
	}
	raw, err := req.Do(ctx).Raw()
	if err != nil {
		return nil, q.WrapErr(err)
	}

	var t metav1.Table
	if err := json.Unmarshal(raw, &t); err != nil {
		return nil, fmt.Errorf("decode table: %w", err)
	}
	if t.Kind != "Table" {
		if t, err = fallbackTable(raw, now); err != nil {
			return nil, err
		}
	}
	return &t, nil
}

// fallbackTable builds a NAME/AGE table from a plain object or list, for
// servers that ignore the Table Accept header.
func fallbackTable(raw []byte, now time.Time) (metav1.Table, error) {
	var u unstructured.Unstructured
	if err := u.UnmarshalJSON(raw); err != nil {
		return metav1.Table{}, fmt.Errorf("decode response: %w", err)
	}
	var items []unstructured.Unstructured
	t := metav1.Table{ColumnDefinitions: []metav1.TableColumnDefinition{{Name: "Name"}, {Name: "Age"}}}
	if u.IsList() {
		list, err := u.ToList()
		if err != nil {
			return metav1.Table{}, fmt.Errorf("decode list: %w", err)
		}
		items = list.Items
		t.Continue = list.GetContinue()
	} else {
		items = []unstructured.Unstructured{u}
	}
	for _, it := range items {
		t.Rows = append(t.Rows, metav1.TableRow{
			Cells:  []any{it.GetName(), Age(it.GetCreationTimestamp().Time, now)},
			Object: MetaObject(it.GetNamespace(), it.GetName()),
		})
	}
	return t, nil
}

// MetaObject is the minimal row object carrying the metadata output.Table
// and rowName read.
func MetaObject(ns, name string) runtime.RawExtension {
	return runtime.RawExtension{Raw: []byte(`{"metadata":{"namespace":` + strconv.Quote(ns) + `,"name":` + strconv.Quote(name) + `}}`)}
}

// RowName reads metadata.name from a Table row's object.
func RowName(row metav1.TableRow) string {
	var obj struct {
		Metadata struct {
			Name string `json:"name"`
		} `json:"metadata"`
	}
	if json.Unmarshal(row.Object.Raw, &obj) != nil {
		return ""
	}
	return obj.Metadata.Name
}

// Client returns the dynamic client for the query's kind and namespace.
func (q Query) Client() dynamic.ResourceInterface {
	res := q.Backend.Dynamic.Resource(q.Kind.GVR())
	if q.Namespace != "" {
		return res.Namespace(q.Namespace)
	}
	return res
}

// Get fetches the named object.
func (q Query) Get(ctx context.Context) (*unstructured.Unstructured, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	obj, err := q.Client().Get(ctx, q.Name, metav1.GetOptions{})
	if err != nil {
		return nil, q.WrapErr(err)
	}
	return obj, nil
}

// List fetches the objects the query selects.
func (q Query) List(ctx context.Context) (*unstructured.UnstructuredList, error) {
	if err := q.validate(); err != nil {
		return nil, err
	}
	list, err := q.Client().List(ctx, metav1.ListOptions{
		LabelSelector: q.LabelSelector,
		FieldSelector: q.FieldSelector,
		Limit:         q.Limit,
		Continue:      q.Continue,
	})
	if err != nil {
		return nil, q.WrapErr(err)
	}
	return list, nil
}

// Age formats the time since t like kubectl's AGE column.
func Age(t, now time.Time) string {
	if t.IsZero() {
		return "<unknown>"
	}
	return duration.HumanDuration(now.Sub(t))
}
