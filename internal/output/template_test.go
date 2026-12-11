package output

import (
	"errors"
	"strings"
	"testing"
)

func TestParseTemplate(t *testing.T) {
	t.Parallel()
	tests := []struct{ in, kind, tmpl string }{
		{"jsonpath={.metadata.name}", TemplateJSONPath, "{.metadata.name}"},
		{" custom-columns=N:.a ", TemplateCustomColumns, "N:.a"},
		{"jsonpath=", TemplateJSONPath, ""},
	}
	for _, tt := range tests {
		kind, tmpl, ok := ParseTemplate(tt.in)
		if !ok || kind != tt.kind || tmpl != tt.tmpl {
			t.Errorf("ParseTemplate(%q) = %q, %q, %v", tt.in, kind, tmpl, ok)
		}
	}
	for _, in := range []string{"yaml", "jsonpath", "go-template={{.}}"} {
		if _, _, ok := ParseTemplate(in); ok {
			t.Errorf("ParseTemplate(%q) ok", in)
		}
	}
}

func pod(name, node string, images ...string) map[string]any {
	cs := make([]any, len(images))
	for i, img := range images {
		cs[i] = map[string]any{"name": "c", "image": img}
	}
	spec := map[string]any{"containers": cs}
	if node != "" {
		spec["nodeName"] = node
	}
	return map[string]any{"kind": "Pod", "metadata": map[string]any{"name": name}, "spec": spec}
}

func TestJSONPath(t *testing.T) {
	t.Parallel()
	list := map[string]any{"kind": "List", "items": []any{pod("a", "n1", "x"), pod("b", "", "y", "z")}}
	tests := []struct {
		tmpl string
		data any
		want string
	}{
		{"{.metadata.name}", pod("a", "", "x"), "a"},
		{".metadata.name", pod("a", "", "x"), "a"},
		{"metadata.name", pod("a", "", "x"), "a"},
		{"{.items[*].metadata.name}", list, "a b"},
		{`{range .items[*]}{.metadata.name}{"\t"}{.spec.nodeName}{"\n"}{end}`, list, "a\tn1\nb\t\n"},
		{"{.spec.missing}", pod("a", "", "x"), ""},
	}
	for _, tt := range tests {
		got, err := JSONPath(tt.tmpl, tt.data)
		if err != nil || got != tt.want {
			t.Errorf("JSONPath(%q) = %q, %v; want %q", tt.tmpl, got, err, tt.want)
		}
	}
	for _, bad := range []string{"{.items[}", "{{x}}"} {
		if _, err := JSONPath(bad, list); err == nil {
			t.Errorf("JSONPath(%q) succeeded", bad)
		}
	}
}

func TestCustomColumns(t *testing.T) {
	t.Parallel()
	items := []any{pod("a", "n1", "x"), pod("b", "", "y", "z")}
	got, err := CustomColumns("name:.metadata.name,NODE:{.spec.nodeName},IMAGES:.spec.containers[*].image", items)
	if err != nil {
		t.Fatal(err)
	}
	want := "NAME  NODE    IMAGES\na     n1      x\nb     <none>  y,z\n"
	if got != want {
		t.Errorf("CustomColumns =\n%s\nwant\n%s", got, want)
	}
	if got, _ := CustomColumns("N:.metadata.name", nil); strings.TrimSpace(got) != "N" {
		t.Errorf("no items = %q", got)
	}
	if got, _ := CustomColumns("V:.a.b", []any{map[string]any{"a": "str"}}); !strings.Contains(got, "<none>") {
		t.Errorf("bad path = %q", got)
	}
	for _, bad := range []string{"NAME", "NAME:", ":.a", "N:.a,", "N:{{x}}", "N:.items[}"} {
		if _, err := CustomColumns(bad, items); !errors.Is(err, ErrFormat) {
			t.Errorf("CustomColumns(%q) = %v, want ErrFormat", bad, err)
		}
	}
}

func TestCustomColumnsKeepsAngleBrackets(t *testing.T) {
	t.Parallel()
	items := []any{map[string]any{"data": map[string]any{"k": "<redacted: 7 bytes> & more"}}}
	got, err := CustomColumns("D:.data", items)
	if err != nil {
		t.Fatal(err)
	}
	if want := "D\n" + `{"k":"<redacted: 7 bytes> & more"}` + "\n"; got != want {
		t.Errorf("CustomColumns = %q, want %q", got, want)
	}
}

func TestCustomColumnsNormalizesWhitespace(t *testing.T) {
	t.Parallel()
	items := []any{map[string]any{"a": "x\ny\tz", "b": "q"}}
	got, err := CustomColumns("A:.a,B:.b", items)
	if err != nil {
		t.Fatal(err)
	}
	if want := "A      B\nx y z  q\n"; got != want {
		t.Errorf("CustomColumns = %q, want %q", got, want)
	}
}

func TestJSONPathKeepsLiteralEscapes(t *testing.T) {
	t.Parallel()
	const lit = "a" + `\` + "u003cb" // backslash, u, 003c: not an angle bracket
	for _, tt := range []struct {
		name string
		data any
		want string
	}{
		{"scalar", map[string]any{"v": lit}, lit},
		{"nested", map[string]any{"v": map[string]any{"k": lit}}, `{"k":"a\\u003cb"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := JSONPath("{.v}", tt.data)
			if err != nil || got != tt.want {
				t.Errorf("JSONPath = %q, %v; want %q", got, err, tt.want)
			}
		})
	}
}

func TestJSONPathKeepsAngleBrackets(t *testing.T) {
	t.Parallel()
	got, err := JSONPath("{.data}", map[string]any{"data": map[string]any{"k": "<redacted: 7 bytes> & more"}})
	if err != nil || got != `{"k":"<redacted: 7 bytes> & more"}` {
		t.Errorf("JSONPath = %q, %v", got, err)
	}
}
