package textdiff

import (
	"fmt"
	"slices"
	"strings"
)

// MaxEdits bounds the edit distance Unified computes exactly. Myers keeps
// one vector per edit step, so memory grows with edits × input size.
const MaxEdits = 2000

type opKind byte

const (
	opEqual  opKind = ' '
	opDelete opKind = '-'
	opInsert opKind = '+'
)

type op struct {
	kind opKind
	line string
}

// Unified returns a unified diff of a and b with the given lines of
// context, or "" when they are equal.
func Unified(aName, bName, a, b string, context int) string {
	if a == b {
		return ""
	}
	al, bl := splitLines(a), splitLines(b)
	ops, ok := diffLines(al, bl)
	if !ok {
		return fmt.Sprintf("--- %s\n+++ %s\n(too many changes to show line by line: %d lines → %d lines)\n", aName, bName, len(al), len(bl))
	}
	var out strings.Builder
	fmt.Fprintf(&out, "--- %s\n+++ %s\n", aName, bName)
	for _, h := range hunks(ops, context) {
		out.WriteString(h)
	}
	return out.String()
}

func splitLines(s string) []string {
	lines := strings.SplitAfter(s, "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	return lines
}

// diffLines computes a shortest edit script with Myers' algorithm. It
// reports false when the edit distance exceeds MaxEdits.
func diffLines(a, b []string) ([]op, bool) {
	n, m := len(a), len(b)
	limit := min(n+m, MaxEdits)
	off := limit + 1
	v := make([]int, 2*off+1)
	// trace[d] is the live window v[-d-1 .. d+1] as it was before step d:
	// step d only reads diagonals within one of [-d, d], so this is all
	// that backtracking needs, not the whole vector.
	var trace [][]int

	for d := 0; d <= limit; d++ {
		trace = append(trace, slices.Clone(v[off-d-1:off+d+2]))
		for k := -d; k <= d; k += 2 {
			x := next(v, k, d, off)
			y := x - k
			for x < n && y < m && a[x] == b[y] {
				x++
				y++
			}
			v[k+off] = x
			if x >= n && y >= m {
				return backtrack(trace, a, b), true
			}
		}
	}
	return nil, false
}

// next picks the furthest-reaching x on diagonal k from diagonals k±1.
func next(v []int, k, d, off int) int {
	if k == -d || (k != d && v[k-1+off] < v[k+1+off]) {
		return v[k+1+off] // move down: insertion
	}
	return v[k-1+off] + 1 // move right: deletion
}

func backtrack(trace [][]int, a, b []string) []op {
	x, y := len(a), len(b)
	var ops []op
	for d := len(trace) - 1; d >= 0; d-- {
		v := trace[d]
		o := d + 1 // index of diagonal 0 in the window
		k := x - y
		var prevK int
		if k == -d || (k != d && v[k-1+o] < v[k+1+o]) {
			prevK = k + 1
		} else {
			prevK = k - 1
		}
		prevX := v[prevK+o]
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
	return ops
}

// hunks groups an edit script into unified-diff hunks.
func hunks(ops []op, context int) []string {
	context = max(0, context)
	var out []string
	aLine, bLine := 1, 1 // line numbers at ops[i]
	i := 0
	for i < len(ops) {
		// Skip to the next change.
		for i < len(ops) && ops[i].kind == opEqual {
			i, aLine, bLine = i+1, aLine+1, bLine+1
		}
		if i == len(ops) {
			break
		}
		start := max(0, i-context)
		aStart, bStart := aLine-(i-start), bLine-(i-start)

		// Extend while changes are within 2*context of each other.
		end := i
		for j := i; j < len(ops); j++ {
			if ops[j].kind != opEqual {
				end = j
			} else if j-end > 2*context {
				break
			}
		}
		stop := min(len(ops), end+context+1)

		var body strings.Builder
		aCount, bCount := 0, 0
		for _, o := range ops[start:stop] {
			body.WriteByte(byte(o.kind))
			body.WriteString(o.line)
			if !strings.HasSuffix(o.line, "\n") {
				body.WriteString("\n\\ No newline at end of file\n")
			}
			if o.kind != opInsert {
				aCount++
			}
			if o.kind != opDelete {
				bCount++
			}
		}
		out = append(out, fmt.Sprintf("@@ -%s +%s @@\n", rangeOf(aStart, aCount), rangeOf(bStart, bCount))+body.String())

		for _, o := range ops[i:stop] {
			if o.kind != opInsert {
				aLine++
			}
			if o.kind != opDelete {
				bLine++
			}
		}
		i = stop
	}
	return out
}

func rangeOf(start, count int) string {
	switch count {
	case 0:
		return fmt.Sprintf("%d,0", start-1)
	case 1:
		return fmt.Sprint(start)
	default:
		return fmt.Sprintf("%d,%d", start, count)
	}
}
