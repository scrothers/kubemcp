package output

import (
	"bytes"
	"fmt"
	"io"
	"reflect"
	"regexp"
	"strings"

	"k8s.io/client-go/util/jsonpath"
)

// Template output kinds, named as kubectl's -o prefixes.
const (
	TemplateJSONPath      = "jsonpath"
	TemplateCustomColumns = "custom-columns"
)

// ParseTemplate splits a kubectl template output value,
// jsonpath=TEMPLATE or custom-columns=SPEC. ok is false for any other
// value, which ParseFormat should handle.
func ParseTemplate(s string) (kind, tmpl string, ok bool) {
	for _, k := range []string{TemplateJSONPath, TemplateCustomColumns} {
		if rest, found := strings.CutPrefix(strings.TrimSpace(s), k+"="); found {
			return k, rest, true
		}
	}
	return "", "", false
}

// relaxed matches the field paths kubectl accepts without braces:
// name1.name2, .name1.name2, {name1.name2} and {.name1.name2}.
var relaxed = regexp.MustCompile(`^\{\.?([^{}]+)\}$|^\.?([^{}]+)$`)

// relax turns a bare field path into a JSONPath template, as kubectl's
// custom-columns does: .metadata.name becomes {.metadata.name}.
func relax(path string) (string, error) {
	m := relaxed.FindStringSubmatch(path)
	if m == nil {
		return "", fmt.Errorf("%w: %q: want a field path such as .metadata.name or {.metadata.name}", ErrFormat, path)
	}
	return "{." + m[1] + m[2] + "}", nil
}

func parseJSONPath(tmpl string) (*jsonpath.JSONPath, error) {
	if !strings.Contains(tmpl, "{") {
		var err error
		if tmpl, err = relax(tmpl); err != nil {
			return nil, err
		}
	}
	jp := jsonpath.New("out").AllowMissingKeys(true)
	if err := jp.Parse(tmpl); err != nil {
		return nil, fmt.Errorf("%w: jsonpath %q: %w", ErrFormat, tmpl, err)
	}
	return jp, nil
}

// JSONPath renders data, an object or a v1 List decoded from JSON,
// through a kubectl JSONPath template such as
// {.items[*].metadata.name}. A template without braces is taken as a
// field path. Missing keys print nothing, as in kubectl.
func JSONPath(tmpl string, data any) (string, error) {
	jp, err := parseJSONPath(tmpl)
	if err != nil {
		return "", err
	}
	results, err := jp.FindResults(data)
	if err != nil {
		return "", fmt.Errorf("jsonpath %q: %w", tmpl, err)
	}
	var b bytes.Buffer
	for _, rs := range results {
		if err := printResults(jp, &b, rs); err != nil {
			return "", fmt.Errorf("jsonpath %q: %w", tmpl, err)
		}
	}
	return b.String(), nil
}

// rawText is printed as is by jsonpath, which prints string kinds verbatim.
type rawText string

// printResults prints rs as jp.PrintResults does, except that maps and lists
// are encoded as JSON without HTML escaping, so <redacted: 7 bytes> reads as
// written. jsonpath marshals them itself, with escaping and no way to turn it
// off, so they are encoded here first.
func printResults(jp *jsonpath.JSONPath, w io.Writer, rs []reflect.Value) error {
	conv := make([]reflect.Value, len(rs))
	for i, r := range rs {
		conv[i] = r
		kind := r.Kind()
		if kind == reflect.Interface {
			kind = r.Elem().Kind()
		}
		switch kind {
		case reflect.Map, reflect.Array, reflect.Slice, reflect.Struct:
			b, err := marshalJSON(r.Interface(), "")
			if err != nil {
				return err
			}
			conv[i] = reflect.ValueOf(rawText(b))
		default:
		}
	}
	return jp.PrintResults(w, conv)
}

// CustomColumns renders items as columns named and filled by spec, a
// kubectl custom-columns spec: NAME:.metadata.name,IMAGE:.spec.containers[*].image.
// Several matches join with commas; none prints <none>.
func CustomColumns(spec string, items []any) (string, error) {
	var (
		header []string
		paths  []*jsonpath.JSONPath
	)
	for col := range strings.SplitSeq(spec, ",") {
		name, path, ok := strings.Cut(col, ":")
		if !ok || name == "" || path == "" {
			return "", fmt.Errorf("%w: custom-columns %q: want NAME:PATH[,NAME:PATH...]", ErrFormat, col)
		}
		tmpl, err := relax(path)
		if err != nil {
			return "", err
		}
		jp, err := parseJSONPath(tmpl)
		if err != nil {
			return "", err
		}
		header = append(header, strings.ToUpper(name))
		paths = append(paths, jp)
	}
	rows := make([][]string, 0, len(items))
	for _, item := range items {
		row := make([]string, 0, len(paths))
		for _, jp := range paths {
			row = append(row, column(jp, item))
		}
		rows = append(rows, row)
	}
	return Columns(header, rows), nil
}

// column renders one cell: every value the path finds, comma-separated.
func column(jp *jsonpath.JSONPath, item any) string {
	results, err := jp.FindResults(item)
	if err != nil {
		return "<none>"
	}
	var vals []string
	for _, rs := range results {
		for _, r := range rs {
			var b bytes.Buffer
			if err := printResults(jp, &b, []reflect.Value{r}); err == nil && b.Len() > 0 {
				vals = append(vals, strings.Join(strings.Fields(b.String()), " "))
			}
		}
	}
	if len(vals) == 0 {
		return "<none>"
	}
	return strings.Join(vals, ",")
}
