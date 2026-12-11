package glob_test

import (
	"errors"
	"testing"

	"github.com/scrothers/kubemcp/internal/glob"
)

func TestMatch(t *testing.T) {
	t.Parallel()
	const arn = "arn:aws:eks:us-east-1:123456789012:cluster/prod"
	tests := []struct {
		pattern, name string
		want          bool
	}{
		{"*", "", true},
		{"*", arn, true},
		{"dev-*", "dev-1", true},
		{"dev-*", "dev-", true},
		{"dev-*", "xdev-1", false},
		{"dev-*", "prod", false},
		{"*prod*", arn, true},
		{"*cluster/prod", arn, true},
		{"arn:aws:eks:*:cluster/p?od", arn, true},
		{"kind-?", "kind-a", true},
		{"kind-?", "kind-ab", false},
		{"kind-[ab]", "kind-b", true},
		{"kind-[ab]", "kind-c", false},
		{"kind-[a-c]", "kind-c", true},
		{"kind-[!a-c]", "kind-c", false},
		{"kind-[!a-c]", "kind-d", true},
		{"kind-[^a]", "kind-b", true},
		{"[]]", "]", true},
		{"[a-]", "-", true},
		{`[\]]`, "]", true},
		{`a\*`, "a*", true},
		{`a\*`, "ab", false},
		{"a.b", "a.b", true},
		{"a.b", "axb", false},
		{"(x)+", "(x)+", true},
		{"exact", "exact", true},
		{"exact", "exactly", false},
	}
	for _, tt := range tests {
		m, err := glob.Compile(tt.pattern)
		if err != nil {
			t.Fatalf("Compile(%q): %v", tt.pattern, err)
		}
		if got := m.Match(tt.name); got != tt.want {
			t.Errorf("%q.Match(%q) = %v, want %v", tt.pattern, tt.name, got, tt.want)
		}
		if m.String() != tt.pattern {
			t.Errorf("String() = %q, want %q", m.String(), tt.pattern)
		}
	}
}

func TestCompileErrors(t *testing.T) {
	t.Parallel()
	for _, p := range []string{`a\`, "[abc", "[", `[a\`, "[!"} {
		if _, err := glob.Compile(p); !errors.Is(err, glob.ErrPattern) {
			t.Errorf("Compile(%q) error = %v, want ErrPattern", p, err)
		}
	}
}

func TestZeroMatcher(t *testing.T) {
	t.Parallel()
	if (glob.Matcher{}).Match("") {
		t.Error("zero Matcher matched")
	}
}

func TestMustCompile(t *testing.T) {
	t.Parallel()
	if !glob.MustCompile("a*").Match("abc") {
		t.Error("MustCompile(a*) didn't match abc")
	}
	defer func() {
		if recover() == nil {
			t.Error("MustCompile of a bad pattern didn't panic")
		}
	}()
	glob.MustCompile("[")
}

func TestSet(t *testing.T) {
	t.Parallel()
	s, err := glob.CompileAll("dev-*", "kind-*")
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]bool{"dev-1": true, "kind-it": true, "prod": false} {
		if got := s.Match(name); got != want {
			t.Errorf("Match(%q) = %v, want %v", name, got, want)
		}
	}
	if got := s.String(); got != "dev-*, kind-*" {
		t.Errorf("String() = %q", got)
	}
	if _, err := glob.CompileAll("ok", "["); err == nil {
		t.Error("CompileAll with a bad pattern succeeded")
	}
	if (glob.Set{}).Match("x") {
		t.Error("empty set matched")
	}
}
