package manifest

import (
	"errors"
	"testing"
)

func TestParse(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		in      string
		want    []string // kind/name
		wantErr error
	}{
		{name: "single yaml", in: "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: a\n", want: []string{"ConfigMap/a"}},
		{name: "multi doc with empties", in: "---\napiVersion: v1\nkind: ConfigMap\nmetadata: {name: a}\n---\n# comment only\n---\napiVersion: apps/v1\nkind: Deployment\nmetadata: {name: b}\n", want: []string{"ConfigMap/a", "Deployment/b"}},
		{name: "json", in: `{"apiVersion":"v1","kind":"Secret","metadata":{"name":"s"}}`, want: []string{"Secret/s"}},
		{name: "list expanded", in: "apiVersion: v1\nkind: List\nitems:\n- {apiVersion: v1, kind: ConfigMap, metadata: {name: a}}\n- {apiVersion: v1, kind: ConfigMap, metadata: {name: b}}\n", want: []string{"ConfigMap/a", "ConfigMap/b"}},
		{name: "typed list expanded", in: "apiVersion: v1\nkind: PodList\nitems:\n- {apiVersion: v1, kind: Pod, metadata: {name: p}}\n", want: []string{"Pod/p"}},
		{name: "custom resource with items is one object", in: "apiVersion: example.com/v1\nkind: Widget\nmetadata: {name: w}\nitems: [a, b]\n", want: []string{"Widget/w"}},
		{name: "empty", in: "---\n", wantErr: ErrEmpty},
		{name: "missing fields", in: "kind: ConfigMap\nmetadata: {}\n", wantErr: ErrInvalid},
		{name: "bad list item", in: "apiVersion: v1\nkind: List\nitems: [3]\n", wantErr: ErrInvalid},
		{name: "invalid list item", in: "apiVersion: v1\nkind: List\nitems: [{kind: ConfigMap}]\n", wantErr: ErrInvalid},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			objs, err := Parse(tt.in)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Parse error = %v, want %v", err, tt.wantErr)
			}
			if len(objs) != len(tt.want) {
				t.Fatalf("Parse = %d objects, want %d", len(objs), len(tt.want))
			}
			for i, o := range objs {
				if got := o.GetKind() + "/" + o.GetName(); got != tt.want[i] {
					t.Errorf("object %d = %s, want %s", i, got, tt.want[i])
				}
			}
		})
	}
}

func TestParseSyntaxError(t *testing.T) {
	t.Parallel()
	if _, err := Parse("apiVersion: v1\nkind: [unclosed\n"); err == nil {
		t.Error("syntax error not reported")
	}
}
