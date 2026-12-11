package textdiff

import (
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
)

func TestUnified(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		a, b    string
		context int
		want    string
	}{
		{name: "equal", a: "x\n", b: "x\n", want: ""},
		{name: "change middle", a: "a\nb\nc\nd\ne\n", b: "a\nb\nC\nd\ne\n", context: 1, want: "--- a\n+++ b\n@@ -2,3 +2,3 @@\n b\n-c\n+C\n d\n"},
		{name: "insert into empty", a: "", b: "x\ny\n", context: 3, want: "--- a\n+++ b\n@@ -0,0 +1,2 @@\n+x\n+y\n"},
		{name: "delete all", a: "x\n", b: "", context: 3, want: "--- a\n+++ b\n@@ -1 +0,0 @@\n-x\n"},
		{name: "no trailing newline", a: "a\nb", b: "a\nc", context: 1, want: "--- a\n+++ b\n@@ -1,2 +1,2 @@\n a\n-b\n\\ No newline at end of file\n+c\n\\ No newline at end of file\n"},
		{
			name: "two hunks", context: 1,
			a:    "1\n2\n3\n4\n5\n6\n7\n8\n9\n",
			b:    "1\nX\n3\n4\n5\n6\n7\nY\n9\n",
			want: "--- a\n+++ b\n@@ -1,3 +1,3 @@\n 1\n-2\n+X\n 3\n@@ -7,3 +7,3 @@\n 7\n-8\n+Y\n 9\n",
		},
		{
			name: "nearby changes merge", context: 1,
			a:    "1\n2\n3\n4\n5\n",
			b:    "1\nX\n3\nY\n5\n",
			want: "--- a\n+++ b\n@@ -1,5 +1,5 @@\n 1\n-2\n+X\n 3\n-4\n+Y\n 5\n",
		},
	}
	for _, tt := range tests {
		if got := Unified("a", "b", tt.a, tt.b, tt.context); got != tt.want {
			t.Errorf("%s:\ngot:\n%s\nwant:\n%s", tt.name, got, tt.want)
		}
	}
}

func TestUnifiedNegativeContext(t *testing.T) {
	t.Parallel()
	got := Unified("a", "b", "1\n2\n3\n", "1\nX\n3\n", -5)
	want := Unified("a", "b", "1\n2\n3\n", "1\nX\n3\n", 0)
	if got != want || !strings.Contains(got, "-2\n+X\n") {
		t.Errorf("negative context:\n%s\nwant:\n%s", got, want)
	}
}

// refDiffLines is the original full-vector-snapshot Myers implementation,
// kept to check the windowed one gives identical edit scripts.
func refDiffLines(a, b []string) ([]op, bool) {
	n, m := len(a), len(b)
	limit := min(n+m, MaxEdits)
	off := limit + 1
	v := make([]int, 2*off+1)
	var trace [][]int
	for d := 0; d <= limit; d++ {
		trace = append(trace, slices.Clone(v))
		for k := -d; k <= d; k += 2 {
			x := next(v, k, d, off)
			y := x - k
			for x < n && y < m && a[x] == b[y] {
				x++
				y++
			}
			v[k+off] = x
			if x >= n && y >= m {
				x, y := n, m
				var ops []op
				for d := len(trace) - 1; d >= 0; d-- {
					v := trace[d]
					k := x - y
					var prevK int
					if k == -d || (k != d && v[k-1+off] < v[k+1+off]) {
						prevK = k + 1
					} else {
						prevK = k - 1
					}
					prevX := v[prevK+off]
					prevY := prevX - prevK
					for x > prevX && y > prevY {
						ops = append(ops, op{opEqual, a[x-1]})
						x--
						y--
					}
					if d == 0 {
						break
					}
					if x == prevX {
						ops = append(ops, op{opInsert, b[y-1]})
						y--
					} else {
						ops = append(ops, op{opDelete, a[x-1]})
						x--
					}
				}
				slices.Reverse(ops)
				return ops, true
			}
		}
	}
	return nil, false
}

func TestDiffLinesMatchesReference(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	gen := func() []string {
		out := make([]string, rng.IntN(30))
		for i := range out {
			out[i] = string(rune('a'+rng.IntN(4))) + "\n"
		}
		return out
	}
	for range 500 {
		a, b := gen(), gen()
		want, wantOK := refDiffLines(a, b)
		got, ok := diffLines(a, b)
		if ok != wantOK || !slices.Equal(got, want) {
			t.Fatalf("diffLines(%q, %q) = %v, %v; want %v, %v", a, b, got, ok, want, wantOK)
		}
	}
}

func TestUnifiedTooManyEdits(t *testing.T) {
	t.Parallel()
	var a, b strings.Builder
	for i := range MaxEdits {
		a.WriteString("a" + string(rune('0'+i%10)) + "\n")
		b.WriteString("b" + string(rune('0'+i%10)) + "\n")
	}
	got := Unified("live", "applied", a.String(), b.String(), 3)
	if !strings.Contains(got, "too many changes") {
		t.Errorf("no summary for huge diff: %.200s", got)
	}
}
