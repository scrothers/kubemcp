package cluster

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"k8s.io/client-go/rest"
)

// The server URLs are never dialed: building clients is offline.
const testKubeconfig = `apiVersion: v1
kind: Config
current-context: alpha
clusters:
- name: a
  cluster:
    server: https://alpha.invalid:6443
- name: b
  cluster:
    server: https://beta.invalid:6443
users:
- name: u
  user:
    token: fake-token-for-tests
contexts:
- name: alpha
  context: {cluster: a, user: u}
- name: beta
  context: {cluster: b, user: u, namespace: team-b}
`

func writeKubeconfig(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write kubeconfig: %v", err)
	}
	return path
}

func TestLoad(t *testing.T) {
	t.Parallel()
	path := writeKubeconfig(t, testKubeconfig)

	tests := []struct {
		name     string
		contexts []string
		want     []string
		wantErr  error
	}{
		{name: "current context by default", want: []string{"alpha"}},
		{name: "explicit order kept", contexts: []string{"beta", "alpha"}, want: []string{"beta", "alpha"}},
		{name: "duplicates dropped", contexts: []string{"beta", "alpha", "beta"}, want: []string{"beta", "alpha"}},
		{name: "unknown context", contexts: []string{"gamma"}, wantErr: ErrUnknownContext},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			set, err := Load(WithKubeconfig(path), WithContexts(tt.contexts...))
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("Load() error = %v, want %v", err, tt.wantErr)
			}
			if err != nil {
				return
			}
			if got := set.Names(); !slices.Equal(got, tt.want) {
				t.Errorf("Names() = %v, want %v", got, tt.want)
			}
			for _, c := range set.All() {
				want := map[string]string{"alpha": "default", "beta": "team-b"}[c.Name]
				if c.Namespace != want {
					t.Errorf("%s Namespace = %q, want %q", c.Name, c.Namespace, want)
				}
			}
		})
	}
}

func TestLoadNoCurrentContext(t *testing.T) {
	t.Parallel()
	path := writeKubeconfig(t, "apiVersion: v1\nkind: Config\n")
	if _, err := Load(WithKubeconfig(path)); !errors.Is(err, ErrNoContext) {
		t.Errorf("Load() error = %v, want ErrNoContext", err)
	}
}

func TestLoadBadKubeconfig(t *testing.T) {
	t.Parallel()
	path := writeKubeconfig(t, "{not yaml")
	if _, err := Load(WithKubeconfig(path)); err == nil {
		t.Error("Load() error = nil, want parse error")
	}
}

func TestNewSetsClientDefaults(t *testing.T) {
	t.Parallel()
	c, err := New("x", &rest.Config{Host: "https://x.invalid"})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if c.Config.QPS != defaultQPS || c.Config.Burst != defaultBurst {
		t.Errorf("QPS/Burst = %v/%v, want %v/%v", c.Config.QPS, c.Config.Burst, defaultQPS, defaultBurst)
	}
	if c.Config.UserAgent != userAgent {
		t.Errorf("UserAgent = %q, want %q", c.Config.UserAgent, userAgent)
	}
	if c.REST() == nil {
		t.Error("REST() = nil")
	}
}

func TestNewNegativeQPSIsUnlimited(t *testing.T) {
	t.Parallel()
	// A negative QPS used to reach NewTokenBucketRateLimiter and panic.
	c, err := New("x", &rest.Config{Host: "https://x.invalid", QPS: -1})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	if c.Config.RateLimiter != nil {
		t.Error("RateLimiter set for negative QPS")
	}
}

func TestSetGet(t *testing.T) {
	t.Parallel()
	set := NewSet(&Cluster{Name: "a"}, &Cluster{Name: "b"})

	if c, err := set.Get(""); err != nil || c.Name != "a" {
		t.Errorf(`Get("") = %v, %v; want a`, c, err)
	}
	if c, err := set.Get("b"); err != nil || c.Name != "b" {
		t.Errorf(`Get("b") = %v, %v; want b`, c, err)
	}
	if _, err := set.Get("z"); !errors.Is(err, ErrUnknownContext) {
		t.Errorf(`Get("z") error = %v, want ErrUnknownContext`, err)
	}
	if _, err := NewSet().Get(""); !errors.Is(err, ErrUnknownContext) {
		t.Errorf(`empty Get("") error = %v, want ErrUnknownContext`, err)
	}
	if got := len(set.All()); got != 2 {
		t.Errorf("len(All()) = %d, want 2", got)
	}
}
