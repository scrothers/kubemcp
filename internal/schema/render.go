package schema

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

// ErrNoField means a requested field path doesn't exist.
var ErrNoField = errors.New("schema: no such field")

const (
	refPrefix       = "#/components/schemas/"
	maxDescription  = 160
	indentPerLevel  = "  "
	truncatedMarker = " …"
)

// Schema is one kind's OpenAPI schema within its group-version document.
type Schema struct {
	GVK      schema.GroupVersionKind
	schemas  map[string]any
	rootName string
}

// RenderOptions controls Render.
type RenderOptions struct {
	// Path is a dotted field path to start from, e.g. "spec.template".
	// Arrays are stepped through transparently.
	Path string
	// Depth is how many levels of fields to show. Values below 1 mean 1.
	Depth int
	// FullDescriptions shows nested field descriptions in full rather than
	// their first sentence.
	FullDescriptions bool
}

// Render returns a kubectl-explain-style description of the kind or of the
// field at opts.Path.
func (s *Schema) Render(opts RenderOptions) (string, error) {
	node, stack := s.resolve(map[string]any{"$ref": refPrefix + s.rootName}, nil)
	var segments []string
	if opts.Path != "" {
		segments = strings.Split(opts.Path, ".")
	}
	for i, seg := range segments {
		next, ok := s.child(node, seg)
		if !ok {
			return "", fmt.Errorf("%w: %s (at %q)", ErrNoField, strings.Join(segments[:i+1], "."), seg)
		}
		node, stack = s.enter(next, stack)
	}

	var b strings.Builder
	fmt.Fprintf(&b, "KIND:     %s\nGROUP:    %s\nVERSION:  %s\n", s.GVK.Kind, groupName(s.GVK.Group), s.GVK.Version)
	if opts.Path != "" {
		fmt.Fprintf(&b, "FIELD:    %s <%s>\n", opts.Path, s.typeName(node))
	}
	if d := description(node); d != "" {
		fmt.Fprintf(&b, "\nDESCRIPTION:\n%s\n", indent(d, indentPerLevel))
	}

	fields := s.fields(node)
	if len(fields) == 0 {
		return b.String(), nil
	}
	b.WriteString("\nFIELDS:\n")
	truncated := s.writeFields(&b, node, stack, 1, max(opts.Depth, 1), opts.FullDescriptions)
	if truncated {
		b.WriteString("\nFields marked " + strings.TrimSpace(truncatedMarker) + " have nested fields; pass a deeper depth or path=<field> to expand them.\n")
	}
	return b.String(), nil
}

// writeFields writes node's fields at level, recursing to depth. It reports
// whether any nested fields were left out.
func (s *Schema) writeFields(b *strings.Builder, node map[string]any, stack []string, level, depth int, full bool) bool {
	required := map[string]bool{}
	reqList, _ := node["required"].([]any)
	for _, r := range reqList {
		if name, ok := r.(string); ok {
			required[name] = true
		}
	}

	truncated := false
	pad := strings.Repeat(indentPerLevel, level)
	for _, name := range s.fields(node) {
		raw, _ := s.child(node, name)
		elem, isRef := elementRef(raw)
		cyclic := isRef && slices.Contains(stack, elem)
		field, fieldStack := s.enter(raw, stack)
		hasChildren := len(s.fields(field)) > 0

		line := pad + name + " <" + s.typeName(field) + ">"
		if required[name] {
			line += " -required-"
		}
		switch {
		case cyclic:
			line += " (recursive)"
		case hasChildren && level >= depth:
			line += truncatedMarker
			truncated = true
		}
		b.WriteString(line + "\n")

		if d := description(field); d != "" {
			if !full {
				d = firstSentence(d)
			}
			b.WriteString(indent(d, pad+indentPerLevel) + "\n")
		}
		if hasChildren && level < depth && !cyclic {
			if s.writeFields(b, field, fieldStack, level+1, depth, full) {
				truncated = true
			}
		}
	}
	return truncated
}

// resolve follows $ref (directly or as a single-element allOf), keeping the
// referring node's description. stack lists the refs followed to get here;
// a ref already on the stack is not followed again, which stops cycles.
func (s *Schema) resolve(node map[string]any, stack []string) (map[string]any, []string) {
	for {
		name, ok := refName(node)
		if !ok || slices.Contains(stack, name) {
			return node, stack
		}
		target, ok := s.schemas[name].(map[string]any)
		if !ok {
			return node, stack
		}
		merged := make(map[string]any, len(target)+1)
		maps.Copy(merged, target)
		if d, ok := node["description"].(string); ok && d != "" {
			merged["description"] = d
		}
		node, stack = merged, append(slices.Clone(stack), name)
	}
}

func refName(node map[string]any) (string, bool) {
	if ref, ok := node["$ref"].(string); ok {
		return strings.TrimPrefix(ref, refPrefix), true
	}
	if all, ok := node["allOf"].([]any); ok && len(all) == 1 {
		if inner, ok := all[0].(map[string]any); ok {
			return refName(inner)
		}
	}
	return "", false
}

// elementRef returns the ref a field ultimately points at: its own, or for
// an array (possibly nested), its element's.
func elementRef(node map[string]any) (string, bool) {
	for range 4 {
		if name, ok := refName(node); ok {
			return name, true
		}
		items, ok := node["items"].(map[string]any)
		if !ok {
			return "", false
		}
		node = items
	}
	return "", false
}

// enter resolves a field for descent, recording an array element's ref on
// the stack too, so recursion through arrays is detected.
func (s *Schema) enter(raw map[string]any, stack []string) (map[string]any, []string) {
	node, stack := s.resolve(raw, stack)
	if elem, ok := elementRef(raw); ok && !slices.Contains(stack, elem) {
		stack = append(slices.Clone(stack), elem)
	}
	return node, stack
}

// container returns the node whose properties hold node's fields: the
// node itself, or for arrays (possibly nested), the element schema.
func (s *Schema) container(node map[string]any) map[string]any {
	for range 4 { // arrays of arrays are rare; bound the walk regardless
		items, ok := node["items"].(map[string]any)
		if !ok {
			return node
		}
		node, _ = s.resolve(items, nil)
	}
	return node
}

// fields returns the sorted field names of node.
func (s *Schema) fields(node map[string]any) []string {
	props, _ := s.container(node)["properties"].(map[string]any)
	names := make([]string, 0, len(props))
	for n := range props {
		names = append(names, n)
	}
	slices.Sort(names)
	return names
}

// child returns the raw schema of a field of node.
func (s *Schema) child(node map[string]any, name string) (map[string]any, bool) {
	props, _ := s.container(node)["properties"].(map[string]any)
	f, ok := props[name].(map[string]any)
	return f, ok
}

// typeName describes a resolved node's type the way kubectl explain does.
func (s *Schema) typeName(node map[string]any) string { return s.typeNameAt(node, 0) }

// maxTypeDepth bounds how far typeName follows items and
// additionalProperties, which can refer back to their own schema.
const maxTypeDepth = 6

func (s *Schema) typeNameAt(node map[string]any, depth int) string {
	if v, _ := node["x-kubernetes-int-or-string"].(bool); v {
		return "int-or-string"
	}
	typ, _ := node["type"].(string)
	if depth >= maxTypeDepth && (typ == "array" || typ == "object") {
		return "any"
	}
	switch typ {
	case "array":
		items, _ := node["items"].(map[string]any)
		item, _ := s.resolve(items, nil)
		return "[]" + s.typeNameAt(item, depth+1)
	case "object":
		if _, hasProps := node["properties"]; hasProps {
			return "object"
		}
		if add, ok := node["additionalProperties"].(map[string]any); ok {
			val, _ := s.resolve(add, nil)
			return "map[string]" + s.typeNameAt(val, depth+1)
		}
		return "object"
	case "":
		if _, hasProps := node["properties"]; hasProps {
			return "object"
		}
		if v, _ := node["x-kubernetes-preserve-unknown-fields"].(bool); v {
			return "object"
		}
		return "any"
	default:
		return typ
	}
}

func description(node map[string]any) string {
	d, _ := node["description"].(string)
	return strings.TrimSpace(d)
}

// firstSentence shortens a description to its first sentence, capped at
// maxDescription runes.
func firstSentence(d string) string {
	d = strings.Join(strings.Fields(d), " ")
	if i := strings.Index(d, ". "); i >= 0 {
		d = d[:i+1]
	}
	if r := []rune(d); len(r) > maxDescription {
		d = string(r[:maxDescription]) + "…"
	}
	return d
}

func indent(s, pad string) string {
	lines := strings.Split(s, "\n")
	for i, l := range lines {
		lines[i] = pad + l
	}
	return strings.Join(lines, "\n")
}

func groupName(g string) string {
	if g == "" {
		return "core"
	}
	return g
}
