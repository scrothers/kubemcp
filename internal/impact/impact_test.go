package impact

import (
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/yaml"
)

// obj parses a YAML manifest into an unstructured object.
func obj(t *testing.T, manifest string) *unstructured.Unstructured {
	t.Helper()
	b, err := yaml.YAMLToJSON([]byte(manifest))
	if err != nil {
		t.Fatalf("yaml: %v", err)
	}
	u := &unstructured.Unstructured{}
	if err := u.UnmarshalJSON(b); err != nil {
		t.Fatalf("manifest: %v", err)
	}
	return u
}

func objs(t *testing.T, manifests ...string) []*unstructured.Unstructured {
	t.Helper()
	out := make([]*unstructured.Unstructured, 0, len(manifests))
	for _, m := range manifests {
		out = append(out, obj(t, m))
	}
	return out
}

// texts renders findings as "level: text" lines.
func texts(fs []Finding) []string {
	out := make([]string, len(fs))
	for i, f := range fs {
		out[i] = f.String()
	}
	return out
}

// wantFindings checks that got has exactly one finding per want, each
// containing the wanted text, in order.
func wantFindings(t *testing.T, got []Finding, want ...string) {
	t.Helper()
	lines := texts(got)
	if len(lines) != len(want) {
		t.Fatalf("findings = %q, want %d matching %q", lines, len(want), want)
	}
	for i, w := range want {
		if !strings.Contains(lines[i], w) {
			t.Errorf("finding %d = %q, want it to contain %q", i, lines[i], w)
		}
	}
}

func TestLevelsAndSort(t *testing.T) {
	t.Parallel()
	fs := []Finding{{Info, "b"}, {Risk, "z"}, {Warn, "a"}, {Info, "a"}, {Risk, "z"}, {Risk, "y"}}
	got := texts(Sort(fs))
	want := []string{"risk: y", "risk: z", "warn: a", "info: a", "info: b"}
	if !slices.Equal(got, want) {
		t.Errorf("Sort = %q, want %q", got, want)
	}
	if fs[0].Text != "b" {
		t.Error("Sort modified its input")
	}
	if Worst(fs) != Risk || Worst(nil) != Info || Worst([]Finding{{Warn, "x"}}) != Warn {
		t.Error("Worst picked the wrong level")
	}
	if Level(9).String() != "info" {
		t.Error("unknown level should read as info")
	}
}

func TestClean(t *testing.T) {
	t.Parallel()
	if got := clean("a\nb\x1b[31mc"); strings.ContainsAny(got, "\n\x1b") {
		t.Errorf("clean kept control characters: %q", got)
	}
	long := clean(strings.Repeat("x", 500))
	if r := []rune(long); len(r) != maxFreeText+1 || !strings.HasSuffix(long, "…") {
		t.Errorf("clean did not truncate: %d runes", len(r))
	}
}

func TestSelectorAtDegrades(t *testing.T) {
	t.Parallel()
	for name, manifest := range map[string]string{
		"missing":   "kind: PodDisruptionBudget\nspec: {}",
		"malformed": "kind: PodDisruptionBudget\nspec: {selector: {matchExpressions: [{key: a, operator: Bogus}]}}",
		"not a map": "kind: PodDisruptionBudget\nspec: {selector: 3}",
	} {
		if selectorAt(obj(t, manifest), "spec", "selector").Matches(labels.Set{"a": "b"}) {
			t.Errorf("%s: selector matched a pod", name)
		}
	}
}
