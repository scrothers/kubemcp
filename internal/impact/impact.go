package impact

import (
	"cmp"
	"slices"
	"strings"
	"unicode"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

// Level says how much a finding matters.
type Level int

// The levels, least to most severe.
const (
	// Info describes an effect the caller should know about.
	Info Level = iota
	// Warn describes an effect that may surprise or interrupt something.
	Warn
	// Risk describes an effect that loses data or takes something down.
	Risk
)

// String returns the level's lowercase name.
func (l Level) String() string {
	switch l {
	case Warn:
		return "warn"
	case Risk:
		return "risk"
	default:
		return "info"
	}
}

// Finding is one effect of a write.
type Finding struct {
	Level Level
	Text  string
}

// String renders the finding as "level: text".
func (f Finding) String() string { return f.Level.String() + ": " + f.Text }

// Sort returns fs ordered most severe first, then by text, without
// duplicates. It doesn't modify fs.
func Sort(fs []Finding) []Finding {
	out := slices.Clone(fs)
	slices.SortFunc(out, func(a, b Finding) int {
		return cmp.Or(cmp.Compare(b.Level, a.Level), strings.Compare(a.Text, b.Text))
	})
	return slices.Compact(out)
}

// Worst returns the most severe level in fs, or Info if fs is empty.
func Worst(fs []Finding) Level {
	worst := Info
	for _, f := range fs {
		worst = max(worst, f.Level)
	}
	return worst
}

// maxFreeText bounds text taken from an annotation or label, which is
// untrusted and can be any length.
const maxFreeText = 80

// clean makes cluster-supplied text safe to put in a one-line finding: it
// replaces control characters, including newlines, and truncates it.
func clean(s string) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, s)
	if r := []rune(s); len(r) > maxFreeText {
		s = string(r[:maxFreeText]) + "…"
	}
	return s
}

// ref names an object as "Kind name".
func ref(u *unstructured.Unstructured) string {
	return u.GetKind() + " " + clean(u.GetName())
}

// replicas reads spec.replicas, which defaults to 1 when unset.
func replicas(u *unstructured.Unstructured) int64 {
	n, found, err := unstructured.NestedInt64(u.Object, "spec", "replicas")
	if err != nil || !found {
		return 1
	}
	return n
}

// selectorAt converts the label selector at path in u. A missing or
// malformed selector selects nothing, as a PodDisruptionBudget's does.
func selectorAt(u *unstructured.Unstructured, path ...string) labels.Selector {
	m, found, err := unstructured.NestedMap(u.Object, path...)
	if err != nil || !found {
		return labels.Nothing()
	}
	var ls metav1.LabelSelector
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(m, &ls); err != nil {
		return labels.Nothing()
	}
	sel, err := metav1.LabelSelectorAsSelector(&ls)
	if err != nil {
		return labels.Nothing()
	}
	return sel
}

// podTemplateLabels returns the labels of the pods a workload creates.
func podTemplateLabels(u *unstructured.Unstructured) labels.Set {
	m, _, _ := unstructured.NestedStringMap(u.Object, "spec", "template", "metadata", "labels")
	return m
}
