package timeline

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// DefaultDepth is how many levels of a field path FieldPaths keeps unless
// told otherwise.
const DefaultDepth = 3

// maxSegment caps one path segment, so odd keys can't flood a table cell.
const maxSegment = 64

// maxValue caps a set value or list key shown in a path.
const maxValue = 32

// dataSections are the top-level fields of a ConfigMap or Secret that
// hold user data. Paths below them name keys, never anything more.
var dataSections = []string{"data", "stringData", "binaryData"}

// FieldPaths summarizes a fieldsV1 document, as managedFields entries
// hold it, into readable paths such as spec.replicas or
// spec.template.spec.containers[app].image.
//
// A path has at most depth levels, counted from the document root;
// anything deeper collapses into its ancestor, and the pod template
// wrappers spec.template and template.spec don't count. List items render
// as [key], with k: keys of several fields as [a=1,b=2] and v: set values
// shown trimmed. For kind ConfigMap and Secret, the children of data,
// stringData and binaryData are key names only; and for a Secret, list
// keys and set values elsewhere are hidden. The paths are sorted and
// unique.
func FieldPaths(raw []byte, kind string, depth int) ([]string, error) {
	var root map[string]any
	if err := json.Unmarshal(raw, &root); err != nil {
		return nil, fmt.Errorf("decode fieldsV1: %w", err)
	}
	if depth <= 0 {
		depth = DefaultDepth
	}
	w := &walker{depth: depth, kind: kind, seen: map[string]bool{}}
	w.walk(root, "", 0, "")
	slices.Sort(w.out)
	return w.out, nil
}

type walker struct {
	depth int
	kind  string
	seen  map[string]bool
	out   []string
}

func (w *walker) add(path string) {
	if path != "" && !w.seen[path] {
		w.seen[path] = true
		w.out = append(w.out, path)
	}
}

func (w *walker) walk(node map[string]any, prefix string, level int, parent string) {
	for k, v := range node {
		child, _ := v.(map[string]any)
		switch {
		case strings.HasPrefix(k, "f:"):
			name := clean(k[2:], maxSegment)
			lvl := level
			if !freeLevel(parent, name) {
				lvl++
			}
			path := join(prefix, name)
			switch {
			case prefix == "" && w.isUserData(name) && hasFields(child):
				for ck := range child {
					if strings.HasPrefix(ck, "f:") {
						w.add(join(path, clean(ck[2:], maxSegment)))
					}
				}
			case hasFields(child) && lvl < w.depth:
				w.walk(child, path, lvl, name)
			default:
				w.add(path)
			}
		case len(k) > 2 && k[1] == ':' && strings.ContainsRune("kvi", rune(k[0])):
			path := prefix + w.item(k)
			if hasFields(child) && level < w.depth {
				w.walk(child, path, level, parent)
			} else {
				w.add(path)
			}
		}
	}
}

// isUserData reports whether a top-level field holds ConfigMap or Secret
// data, whose children are listed by key only.
func (w *walker) isUserData(name string) bool {
	return (w.kind == "ConfigMap" || w.kind == "Secret") && slices.Contains(dataSections, name)
}

// item renders a k:, v: or i: list selector.
func (w *walker) item(k string) string {
	if w.kind == "Secret" {
		return "[…]"
	}
	body := k[2:]
	switch k[0] {
	case 'k':
		var keys map[string]any
		if err := json.Unmarshal([]byte(body), &keys); err != nil {
			return "[?]"
		}
		names := make([]string, 0, len(keys))
		for n := range keys {
			names = append(names, n)
		}
		slices.Sort(names)
		if len(names) == 1 {
			return "[" + clean(fmt.Sprint(keys[names[0]]), maxValue) + "]"
		}
		parts := make([]string, len(names))
		for i, n := range names {
			parts[i] = clean(n, maxSegment) + "=" + clean(fmt.Sprint(keys[n]), maxValue)
		}
		return "[" + strings.Join(parts, ",") + "]"
	case 'v':
		return "[" + clean(strings.Trim(body, `"`), maxValue) + "]"
	default:
		return "[" + clean(body, maxValue) + "]"
	}
}

// freeLevel reports whether name, below parent, is one of the pod
// template wrappers that don't count against the depth.
func freeLevel(parent, name string) bool {
	switch parent + "." + name {
	case "spec.template", "template.spec", "spec.jobTemplate", "jobTemplate.spec":
		return true
	}
	return false
}

// hasFields reports whether a fieldsV1 node has anything below it beyond
// its own "." marker.
func hasFields(node map[string]any) bool {
	for k := range node {
		if k != "." {
			return true
		}
	}
	return false
}

func join(prefix, name string) string {
	if prefix == "" {
		return name
	}
	return prefix + "." + name
}

// clean makes s safe for one table cell: control characters become
// spaces, and it is cut to max runes.
func clean(s string, limit int) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	s = strings.Join(strings.Fields(s), " ")
	if utf8.RuneCountInString(s) > limit {
		return string([]rune(s)[:limit]) + "…"
	}
	return s
}

// hasPath reports whether a fieldsV1 document owns the field at path,
// given as plain names such as "metadata", "annotations", "a/b".
func hasPath(node map[string]any, path []string) bool {
	if len(path) == 0 {
		return true
	}
	child, ok := node["f:"+path[0]].(map[string]any)
	return ok && hasPath(child, path[1:])
}
