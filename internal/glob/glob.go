package glob

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// ErrPattern reports a malformed pattern.
var ErrPattern = errors.New("glob: bad pattern")

// Matcher is a compiled pattern.
type Matcher struct {
	pattern string
	re      *regexp.Regexp
}

// Compile parses pattern. In it, * matches any run of characters (none
// included), ? matches one character, [abc], [a-z] and [!a-z] match one
// character in or not in a class, and \ makes the next character literal.
// Everything else matches itself.
func Compile(pattern string) (Matcher, error) {
	var b strings.Builder
	b.WriteString(`^`)
	rs := []rune(pattern)
	for i := 0; i < len(rs); i++ {
		switch r := rs[i]; r {
		case '*':
			b.WriteString(`.*`)
		case '?':
			b.WriteString(`.`)
		case '\\':
			if i+1 == len(rs) {
				return Matcher{}, fmt.Errorf("%w %q: trailing backslash", ErrPattern, pattern)
			}
			i++
			b.WriteString(regexp.QuoteMeta(string(rs[i])))
		case '[':
			end, class, err := parseClass(rs, i)
			if err != nil {
				return Matcher{}, fmt.Errorf("%w %q: %w", ErrPattern, pattern, err)
			}
			b.WriteString(class)
			i = end
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString(`$`)
	re, err := regexp.Compile(b.String())
	if err != nil {
		return Matcher{}, fmt.Errorf("%w %q: %w", ErrPattern, pattern, err)
	}
	return Matcher{pattern: pattern, re: re}, nil
}

// parseClass translates the class starting at rs[start], '[', to a regexp
// class. It returns the index of the closing ']'.
func parseClass(rs []rune, start int) (int, string, error) {
	var b strings.Builder
	b.WriteString(`[`)
	i := start + 1
	if i < len(rs) && (rs[i] == '!' || rs[i] == '^') {
		b.WriteString(`^`)
		i++
	}
	empty := true
	for ; i < len(rs); i++ {
		r := rs[i]
		switch {
		case r == ']' && !empty:
			b.WriteString(`]`)
			return i, b.String(), nil
		case r == '\\':
			if i+1 == len(rs) {
				return 0, "", errors.New("trailing backslash")
			}
			i++
			b.WriteString(regexp.QuoteMeta(string(rs[i])))
		case r == '-' && !empty && i+1 < len(rs) && rs[i+1] != ']':
			b.WriteString(`-`)
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
		empty = false
	}
	return 0, "", errors.New("unclosed [")
}

// MustCompile is Compile for patterns known to be valid. It panics on a
// bad pattern.
func MustCompile(pattern string) Matcher {
	m, err := Compile(pattern)
	if err != nil {
		panic(err)
	}
	return m
}

// Match reports whether name matches the whole pattern.
func (m Matcher) Match(name string) bool { return m.re != nil && m.re.MatchString(name) }

// String returns the pattern as written.
func (m Matcher) String() string { return m.pattern }

// Set is a list of patterns; a name matches if any pattern does.
type Set []Matcher

// CompileAll compiles every pattern.
func CompileAll(patterns ...string) (Set, error) {
	s := make(Set, 0, len(patterns))
	for _, p := range patterns {
		m, err := Compile(p)
		if err != nil {
			return nil, err
		}
		s = append(s, m)
	}
	return s, nil
}

// Match reports whether any pattern in s matches name.
func (s Set) Match(name string) bool {
	for _, m := range s {
		if m.Match(name) {
			return true
		}
	}
	return false
}

// String joins the patterns with ", ".
func (s Set) String() string {
	ps := make([]string, len(s))
	for i, m := range s {
		ps[i] = m.pattern
	}
	return strings.Join(ps, ", ")
}
