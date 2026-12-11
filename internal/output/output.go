package output

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// ErrFormat is returned for an unknown output format.
var ErrFormat = errors.New("output: unknown format")

// Format selects how objects are rendered.
type Format string

// Output formats, named as kubectl's -o values. FormatTable is kubectl's
// default human-readable output.
const (
	FormatTable Format = "table"
	FormatWide  Format = "wide"
	FormatName  Format = "name"
	FormatYAML  Format = "yaml"
	FormatJSON  Format = "json"
)

// ParseFormat validates s against the allowed formats, returning def when
// s is empty.
func ParseFormat(s string, def Format, allowed ...Format) (Format, error) {
	f := Format(strings.ToLower(strings.TrimSpace(s)))
	if f == "" {
		return def, nil
	}
	if slices.Contains(allowed, f) {
		return f, nil
	}
	names := make([]string, 0, len(allowed))
	for _, a := range allowed {
		names = append(names, string(a))
	}
	return "", fmt.Errorf("%w: %q (want one of: %s)", ErrFormat, s, strings.Join(names, ", "))
}

const lastAppliedAnnotation = "kubectl.kubernetes.io/last-applied-configuration"

// Clean removes managedFields and the last-applied annotation from u and,
// unless revealSecrets is set, replaces the values of a core/v1 Secret's
// data and stringData with a size placeholder. It modifies u in place.
func Clean(u *unstructured.Unstructured, revealSecrets bool) {
	unstructured.RemoveNestedField(u.Object, "metadata", "managedFields")
	if ann := u.GetAnnotations(); ann != nil {
		if _, ok := ann[lastAppliedAnnotation]; ok {
			delete(ann, lastAppliedAnnotation)
			if len(ann) == 0 {
				unstructured.RemoveNestedField(u.Object, "metadata", "annotations")
			} else {
				u.SetAnnotations(ann)
			}
		}
	}
	if !revealSecrets && u.GetAPIVersion() == "v1" && u.GetKind() == "Secret" {
		redact(u.Object, "data", true)
		redact(u.Object, "stringData", false)
	}
}

// redact replaces each value in the map at field with a placeholder giving
// its decoded size. Secret data values are base64; stringData values aren't.
func redact(obj map[string]any, field string, base64Encoded bool) {
	m, ok := obj[field].(map[string]any)
	if !ok {
		return
	}
	for k, v := range m {
		m[k] = fmt.Sprintf("<redacted: %d bytes>", redactedSize(v, base64Encoded))
	}
}

// redactedSize is the decoded size of a Secret value. Values that aren't
// valid base64, or aren't strings, fall back to their encoded length.
func redactedSize(v any, base64Encoded bool) int {
	s, ok := v.(string)
	if !ok {
		b, err := marshalJSON(v, "")
		if err != nil {
			return 0
		}
		return len(b)
	}
	if base64Encoded {
		if b, err := base64.StdEncoding.DecodeString(s); err == nil {
			return len(b)
		}
		if b, err := base64.RawStdEncoding.DecodeString(s); err == nil {
			return len(b)
		}
	}
	return len(s)
}

// Encode renders v as YAML or JSON. FormatTable is not valid here.
func Encode(v any, f Format) (string, error) {
	switch f {
	case FormatYAML:
		b, err := yaml.Marshal(v)
		if err != nil {
			return "", fmt.Errorf("output: yaml: %w", err)
		}
		return string(b), nil
	case FormatJSON:
		b, err := marshalJSON(v, "  ")
		if err != nil {
			return "", fmt.Errorf("output: json: %w", err)
		}
		return string(b), nil
	default:
		return "", fmt.Errorf("%w: %q cannot encode objects", ErrFormat, f)
	}
}

// marshalJSON encodes v as JSON, indented when indent is not empty, without
// escaping <, > and & the way encoding/json does by default, and without a
// trailing newline.
func marshalJSON(v any, indent string) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if indent != "" {
		enc.SetIndent("", indent)
	}
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// TableOptions controls Table rendering.
type TableOptions struct {
	// Wide includes columns the server marks as low priority.
	Wide bool
	// Namespace prepends a NAMESPACE column, read from each row's object
	// metadata. Request the table with includeObject=Metadata.
	Namespace bool
}

// Table renders a server-side Table as tab-aligned text with a header row.
func Table(t *metav1.Table, opts TableOptions) string {
	var cols []int
	header := make([]string, 0, len(t.ColumnDefinitions)+1)
	if opts.Namespace {
		header = append(header, "NAMESPACE")
	}
	for i, c := range t.ColumnDefinitions {
		if c.Priority == 0 || opts.Wide {
			cols = append(cols, i)
			header = append(header, strings.ToUpper(c.Name))
		}
	}

	// The tabwriter wraps a strings.Builder, which never returns an error,
	// so write and flush errors are impossible and ignored.
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, strings.Join(header, "\t"))
	for _, row := range t.Rows {
		cells := make([]string, 0, len(header))
		if opts.Namespace {
			cells = append(cells, rowNamespace(row))
		}
		for _, i := range cols {
			var v any
			if i < len(row.Cells) {
				v = row.Cells[i]
			}
			cells = append(cells, Cell(v))
		}
		_, _ = fmt.Fprintln(w, strings.Join(cells, "\t"))
	}
	_ = w.Flush()
	return b.String()
}

func rowNamespace(row metav1.TableRow) string {
	var obj struct {
		Metadata struct {
			Namespace string `json:"namespace"`
		} `json:"metadata"`
	}
	if len(row.Object.Raw) == 0 || json.Unmarshal(row.Object.Raw, &obj) != nil {
		return ""
	}
	return obj.Metadata.Namespace
}

// Cell formats one table cell value on a single line.
func Cell(v any) string {
	var s string
	switch x := v.(type) {
	case nil:
		return "<none>"
	case string:
		s = x
	case float64:
		if x == math.Trunc(x) && math.Abs(x) < 1e15 {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'g', -1, 64)
	case int64:
		return strconv.FormatInt(x, 10)
	case bool:
		return strconv.FormatBool(x)
	default:
		s = fmt.Sprint(x)
	}
	return strings.Join(strings.Fields(s), " ")
}

// Columns renders rows under header as aligned columns, as the table
// output does.
func Columns(header []string, rows [][]string) string {
	// The tabwriter wraps a strings.Builder, which never returns an error.
	var b strings.Builder
	w := tabwriter.NewWriter(&b, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, strings.Join(header, "\t"))
	for _, r := range rows {
		_, _ = fmt.Fprintln(w, strings.Join(r, "\t"))
	}
	_ = w.Flush()
	return b.String()
}
