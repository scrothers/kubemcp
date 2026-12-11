package main

import (
	"fmt"
	"strings"

	"github.com/scrothers/kubemcp/internal/glob"
)

// writeFlag is --allow-write: alone (or =true) it allows writes to every
// context; =PATTERN allows them to matching contexts only, and may repeat
// or list patterns with commas; =false clears it.
type writeFlag struct{ set glob.Set }

// IsBoolFlag lets --allow-write stand alone.
func (*writeFlag) IsBoolFlag() bool { return true }

func (f *writeFlag) String() string {
	if f == nil {
		return ""
	}
	return f.set.String()
}

func (f *writeFlag) Set(v string) error {
	// Only true and false are booleans: ParseBool would also take 1, t, F
	// and so on, which are plausible context names.
	if strings.EqualFold(v, "true") || strings.EqualFold(v, "false") {
		f.set = nil
		if strings.EqualFold(v, "true") {
			f.set = glob.Set{glob.MustCompile("*")}
		}
		return nil
	}
	for p := range strings.SplitSeq(v, ",") {
		p = strings.TrimSpace(p)
		if p == "" {
			return fmt.Errorf("empty context pattern in %q", v)
		}
		m, err := glob.Compile(p)
		if err != nil {
			return err
		}
		f.set = append(f.set, m)
	}
	return nil
}
