package main

import (
	"strings"
	"testing"
)

func TestAllowWriteFlag(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		args []string
		want string
		yes  []string
		no   []string
	}{
		{name: "unset", want: "", no: []string{"kind-a"}},
		{name: "bare", args: []string{"--allow-write"}, want: "*", yes: []string{"kind-a", "arn:aws:eks:x:cluster/p"}},
		{name: "true", args: []string{"--allow-write=true"}, want: "*", yes: []string{"x"}},
		{name: "false resets", args: []string{"--allow-write=dev-*", "--allow-write=false"}, want: "", no: []string{"dev-1"}},
		{name: "pattern", args: []string{"--allow-write=dev-*"}, want: "dev-*", yes: []string{"dev-1"}, no: []string{"prod"}},
		{name: "repeat and comma", args: []string{"--allow-write=dev-*, kind-?", "--allow-write=*-test"}, want: "dev-*, kind-?, *-test",
			yes: []string{"dev-1", "kind-a", "eu-test"}, no: []string{"kind-ab", "prod"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg, err := parseFlags(tt.args)
			if err != nil {
				t.Fatal(err)
			}
			if got := cfg.allowWrite.String(); got != tt.want {
				t.Errorf("patterns = %q, want %q", got, tt.want)
			}
			for _, n := range tt.yes {
				if !cfg.allowWrite.set.Match(n) {
					t.Errorf("%q not writable", n)
				}
			}
			for _, n := range tt.no {
				if cfg.allowWrite.set.Match(n) {
					t.Errorf("%q writable", n)
				}
			}
		})
	}
}

func TestAllowWriteBooleansOnly(t *testing.T) {
	t.Parallel()
	for _, v := range []string{"1", "t", "T", "f", "F", "0"} {
		cfg, err := parseFlags([]string{"--allow-write=" + v})
		if err != nil {
			t.Fatal(err)
		}
		if got := cfg.allowWrite.String(); got != v {
			t.Errorf("--allow-write=%s: patterns = %q, want it as a pattern", v, got)
		}
	}
	cfg, err := parseFlags([]string{"--allow-write=TRUE"})
	if err != nil || cfg.allowWrite.String() != "*" {
		t.Errorf("--allow-write=TRUE: %v, %q", err, cfg.allowWrite.String())
	}
}

func TestParseFlagsRejectsStrayArgs(t *testing.T) {
	t.Parallel()
	_, err := parseFlags([]string{"--allow-write", "dev-*", "--context", "prod"})
	if err == nil || !strings.Contains(err.Error(), "--allow-write=dev-*") {
		t.Errorf("err = %v, want suggestion of --allow-write=dev-*", err)
	}
	_, err = parseFlags([]string{"--context", "a", "extra"})
	if err == nil || strings.Contains(err.Error(), "--allow-write") {
		t.Errorf("err = %v, want plain unexpected-argument error", err)
	}
}

func TestAllowWriteFlagErrors(t *testing.T) {
	t.Parallel()
	for _, arg := range []string{"--allow-write=[", "--allow-write=a,,b", "--allow-write="} {
		if _, err := parseFlags([]string{arg}); err == nil {
			t.Errorf("parseFlags(%q) succeeded", arg)
		}
	}
	var f *writeFlag
	if f.String() != "" {
		t.Error("nil flag String() not empty")
	}
}
