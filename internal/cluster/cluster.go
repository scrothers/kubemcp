package cluster

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/flowcontrol"
)

// ErrNoContext is returned when no context was requested and the kubeconfig
// has no current context.
var ErrNoContext = errors.New("cluster: no context selected and kubeconfig has no current-context")

// ErrUnknownContext is returned when a requested context is not served.
var ErrUnknownContext = errors.New("cluster: unknown context")

// Default client rate limits. client-go's defaults (5 QPS, burst 10) are
// tuned for controllers; an agent issuing bursts of reads needs more headroom.
const (
	defaultQPS   = 50
	defaultBurst = 100
	userAgent    = "kubemcp"
)

// Cluster is one kubeconfig context and the clients bound to it.
type Cluster struct {
	// Name is the kubeconfig context name.
	Name string
	// Namespace is the context's default namespace ("default" if unset).
	Namespace string
	// Timeout bounds each one-shot API request; 0 means none.
	Timeout   time.Duration
	Config    *rest.Config
	Dynamic   dynamic.Interface
	Discovery *discovery.DiscoveryClient
	// Metadata reads objects' metadata only, for cheap watches.
	Metadata metadata.Interface
}

// REST returns an unversioned REST client rooted at the API server, for raw
// requests with custom Accept headers.
func (c *Cluster) REST() rest.Interface {
	return c.Discovery.RESTClient()
}

// Set is the ordered collection of clusters kubemcp serves. The first one is
// the default when a caller names no context.
type Set struct {
	clusters []*Cluster
}

// NewSet returns a Set over clusters, in the given order.
func NewSet(clusters ...*Cluster) *Set {
	return &Set{clusters: slices.Clone(clusters)}
}

// All returns the clusters in order.
func (s *Set) All() []*Cluster {
	return slices.Clone(s.clusters)
}

// Get returns the cluster for a context name, or the default cluster when
// name is empty.
func (s *Set) Get(name string) (*Cluster, error) {
	if name == "" && len(s.clusters) > 0 {
		return s.clusters[0], nil
	}
	for _, c := range s.clusters {
		if c.Name == name {
			return c, nil
		}
	}
	return nil, fmt.Errorf("%w: %q (served: %v)", ErrUnknownContext, name, s.Names())
}

// Names returns the context names in order.
func (s *Set) Names() []string {
	names := make([]string, 0, len(s.clusters))
	for _, c := range s.clusters {
		names = append(names, c.Name)
	}
	return names
}

// Option configures Load and New.
type Option func(*loadOptions)

type loadOptions struct {
	kubeconfig string
	contexts   []string
	timeout    time.Duration
}

// WithKubeconfig loads from an explicit kubeconfig path instead of the
// standard loading rules ($KUBECONFIG, then ~/.kube/config).
func WithKubeconfig(path string) Option {
	return func(o *loadOptions) { o.kubeconfig = path }
}

// WithContexts selects the contexts to serve. Without it, Load serves the
// kubeconfig's current context.
func WithContexts(names ...string) Option {
	return func(o *loadOptions) { o.contexts = append(o.contexts, names...) }
}

// WithRequestTimeout bounds each one-shot API request (watches, followed
// logs and streams excepted). 0 means no bound. The default is
// DefaultRequestTimeout.
func WithRequestTimeout(d time.Duration) Option {
	return func(o *loadOptions) { o.timeout = d }
}

// Load reads the kubeconfig and builds a Cluster for each selected context.
func Load(opts ...Option) (*Set, error) {
	var o loadOptions
	for _, opt := range opts {
		opt(&o)
	}

	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if o.kubeconfig != "" {
		rules.ExplicitPath = o.kubeconfig
	}
	raw, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{}).RawConfig()
	if err != nil {
		return nil, fmt.Errorf("cluster: load kubeconfig: %w", err)
	}

	// Serve each context once, in the order given.
	var names []string
	seen := map[string]bool{}
	for _, n := range o.contexts {
		if !seen[n] {
			seen[n] = true
			names = append(names, n)
		}
	}
	if len(names) == 0 {
		if raw.CurrentContext == "" {
			return nil, ErrNoContext
		}
		names = []string{raw.CurrentContext}
	}

	clusters := make([]*Cluster, 0, len(names))
	for _, name := range names {
		kctx, ok := raw.Contexts[name]
		if !ok {
			return nil, fmt.Errorf("%w: %q not in kubeconfig", ErrUnknownContext, name)
		}
		cfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, &clientcmd.ConfigOverrides{CurrentContext: name}).ClientConfig()
		if err != nil {
			return nil, fmt.Errorf("cluster: context %q: %w", name, err)
		}
		c, err := New(name, cfg, opts...)
		if err != nil {
			return nil, err
		}
		if kctx.Namespace != "" {
			c.Namespace = kctx.Namespace
		}
		clusters = append(clusters, c)
	}
	return NewSet(clusters...), nil
}

// New builds the clients for one context from its rest.Config. Of opts,
// only WithRequestTimeout applies.
func New(name string, cfg *rest.Config, opts ...Option) (*Cluster, error) {
	o := loadOptions{timeout: DefaultRequestTimeout}
	for _, opt := range opts {
		opt(&o)
	}
	cfg = rest.CopyConfig(cfg)
	cfg.WarningHandlerWithContext = warningHandler{context: name}
	if cfg.QPS == 0 {
		cfg.QPS = defaultQPS
	}
	if cfg.Burst == 0 {
		cfg.Burst = defaultBurst
	}
	// One token bucket for every client of this context; each client would
	// otherwise build its own and together exceed the limit.
	// Like client-go, a negative QPS means no client-side limit.
	if cfg.RateLimiter == nil && cfg.QPS > 0 {
		cfg.RateLimiter = flowcontrol.NewTokenBucketRateLimiter(cfg.QPS, cfg.Burst)
	}
	cfg.UserAgent = userAgent
	if o.timeout > 0 {
		cfg.Wrap(func(rt http.RoundTripper) http.RoundTripper {
			return &timeoutTransport{next: rt, timeout: o.timeout}
		})
	}

	dyn, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("cluster: context %q: dynamic client: %w", name, err)
	}
	meta, err := metadata.NewForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("cluster: context %q: metadata client: %w", name, err)
	}
	disc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("cluster: context %q: discovery client: %w", name, err)
	}
	return &Cluster{Name: name, Namespace: "default", Timeout: o.timeout, Config: cfg, Dynamic: dyn, Discovery: disc, Metadata: meta}, nil
}
