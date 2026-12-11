package kube

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	k8sschema "k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/scrothers/kubemcp/internal/glob"
	"github.com/scrothers/kubemcp/internal/registry"
	"github.com/scrothers/kubemcp/internal/resolve"
	"github.com/scrothers/kubemcp/internal/schema"
)

// ErrNoBackends is returned by NewClusters when given no clusters.
var ErrNoBackends = errors.New("kube: no backends")

// ErrReadOnly reports a write to a context kubemcp may not change.
var ErrReadOnly = errors.New("read-only")

// ReadOnlyError is a write refused by the --allow-write gate. It matches
// ErrReadOnly.
type ReadOnlyError struct {
	Context string
	Reason  string
}

func (e *ReadOnlyError) Error() string {
	return fmt.Sprintf("context %q is read-only: %s", e.Context, e.Reason)
}

// Is makes errors.Is(err, ErrReadOnly) hold.
func (e *ReadOnlyError) Is(target error) bool { return target == ErrReadOnly }

// MaxOutputBytes caps a single tool or resource result so one call can't
// flood the model's context window.
const MaxOutputBytes = 256 << 10

// Catalog is the view of a registry the server needs.
type Catalog interface {
	Snapshot() *registry.Snapshot
}

// SchemaSource looks up a kind's OpenAPI schema.
type SchemaSource interface {
	Lookup(ctx context.Context, gvk k8sschema.GroupVersionKind) (*schema.Schema, error)
}

// Backend is one served cluster.
type Backend struct {
	// Name is the kubeconfig context name callers pass as "context".
	Name string
	// Namespace is the default for namespaced kinds when a call names none.
	Namespace string
	Dynamic   dynamic.Interface
	// REST is an unversioned client rooted at the API server, used for
	// server-side Table rendering.
	REST    rest.Interface
	Catalog Catalog
	// Schemas serves explain. Optional.
	Schemas SchemaSource
	// Start begins the context's discovery. Connect calls it once, on first
	// use. Optional: nil means discovery is already running.
	Start     func()
	startOnce sync.Once

	// Timeout is the request timeout the clients enforce, for messages.
	Timeout time.Duration
	// PluginOutput returns at most n recent lines a credential plugin
	// wrote to stderr since a time, to quote when it fails. Optional.
	PluginOutput func(since time.Time, n int) []string
	// Config opens the streams exec, cp and port-forward use. Optional:
	// without it those tools report an error.
	Config *rest.Config
}

// Clusters is the set of served backends. The first is the default.
type Clusters struct {
	backends []*Backend
	byName   map[string]*Backend
	// write matches the contexts write tools may change; empty means none.
	write glob.Set
}

// NewClusters indexes backends by name.
func NewClusters(backends []*Backend) (*Clusters, error) {
	if len(backends) == 0 {
		return nil, ErrNoBackends
	}
	c := &Clusters{backends: backends, byName: make(map[string]*Backend, len(backends))}
	for _, b := range backends {
		if _, dup := c.byName[b.Name]; dup {
			return nil, fmt.Errorf("kube: duplicate backend %q", b.Name)
		}
		c.byName[b.Name] = b
	}
	return c, nil
}

// All returns the backends, default first. The slice is shared.
func (c *Clusters) All() []*Backend { return c.backends }

// ContextList names the served contexts and the default, for messages.
// When writes are allowed to some contexts but not all, the others are
// marked read-only.
func (c *Clusters) ContextList() string {
	mark := c.Partial()
	names := make([]string, 0, len(c.backends))
	for _, b := range c.backends {
		if mark && !c.write.Match(b.Name) {
			names = append(names, b.Name+" (read-only)")
			continue
		}
		names = append(names, b.Name)
	}
	return strings.Join(names, ", ") + " (default " + c.backends[0].Name + ")"
}

// SetWritable sets the patterns of the contexts write tools may change.
// Call it before serving, as it takes no lock; an empty set allows none.
func (c *Clusters) SetWritable(patterns glob.Set) { c.write = patterns }

// WritePatterns returns the patterns SetWritable set.
func (c *Clusters) WritePatterns() glob.Set { return c.write }

// Writable reports whether write tools may change the named context
// (empty for the default). It reads the patterns without a lock, so
// SetWritable must be called before serving.
func (c *Clusters) Writable(name string) bool {
	b, err := c.Lookup(name)
	return err == nil && c.write.Match(b.Name)
}

// Partial reports whether write tools are enabled but some served
// contexts are read-only.
func (c *Clusters) Partial() bool {
	if len(c.write) == 0 {
		return false
	}
	for _, b := range c.backends {
		if !c.write.Match(b.Name) {
			return true
		}
	}
	return false
}

// CheckWritable returns an error unless write tools may change the named
// context (empty for the default).
func (c *Clusters) CheckWritable(name string) error {
	b, err := c.Lookup(name)
	if err != nil {
		return err
	}
	if c.write.Match(b.Name) {
		return nil
	}
	if len(c.write) == 0 {
		return &ReadOnlyError{Context: b.Name, Reason: "start kubemcp with --allow-write to change it"}
	}
	return &ReadOnlyError{Context: b.Name, Reason: "kubemcp allows writes only to contexts matching " + c.write.String() + " (--allow-write)"}
}

// Lookup returns the backend for a context name, or the default, without
// connecting it.
func (c *Clusters) Lookup(name string) (*Backend, error) {
	if name == "" {
		return c.backends[0], nil
	}
	if b, ok := c.byName[name]; ok {
		return b, nil
	}
	return nil, fmt.Errorf("unknown context %q; served: %s", name, c.ContextList())
}

// Backend returns the backend for a context name, or the default,
// connecting it first if this is its first use. It fails if the context
// can't be reached.
func (c *Clusters) Backend(ctx context.Context, name string) (*Backend, error) {
	b, err := c.Lookup(name)
	if err != nil {
		return nil, err
	}
	if err := b.Connect(ctx); err != nil {
		return nil, err
	}
	return b, nil
}

// Resolve resolves a context and kind query together.
func (c *Clusters) Resolve(ctx context.Context, contextName, kindQuery string) (*Backend, registry.Kind, error) {
	b, err := c.Backend(ctx, contextName)
	if err != nil {
		return nil, registry.Kind{}, err
	}
	k, err := resolve.Kind(b.Catalog.Snapshot(), kindQuery)
	if err != nil {
		return nil, registry.Kind{}, fmt.Errorf("context %q: %w", b.Name, err)
	}
	return b, k, nil
}

// Target is one resolved resource type and the names requested of it.
type Target struct {
	Kind  registry.Kind
	Names []string
}

// Queries expands the target into one query per name, or one list query.
func (t Target) Queries(base Query) []Query {
	base.Kind = t.Kind
	if len(t.Names) == 0 {
		return []Query{base}
	}
	qs := make([]Query, 0, len(t.Names))
	for _, n := range t.Names {
		q := base
		q.Name = n
		qs = append(qs, q)
	}
	return qs
}

// ResolveTargets parses kubectl resource arguments and resolves each type.
func (c *Clusters) ResolveTargets(ctx context.Context, contextName, resource string) (*Backend, []Target, error) {
	refs, err := ParseResources(resource)
	if err != nil {
		return nil, nil, err
	}
	b, err := c.Backend(ctx, contextName)
	if err != nil {
		return nil, nil, err
	}
	snap := b.Catalog.Snapshot()
	targets := make([]Target, 0, len(refs))
	for _, r := range refs {
		k, err := resolve.Kind(snap, r.Kind)
		if err != nil {
			return nil, nil, fmt.Errorf("context %q: %w", b.Name, err)
		}
		targets = append(targets, Target{Kind: k, Names: r.Names})
	}
	return b, targets, nil
}

// NamespaceFor picks the namespace for a kind, honoring -n and -A.
func NamespaceFor(b *Backend, k registry.Kind, ns string, all bool) string {
	switch {
	case !k.Namespaced, all:
		return ""
	case ns != "":
		return ns
	default:
		return b.Namespace
	}
}

// DefaultHint is how to narrow a query whose output was cut.
const DefaultHint = "narrow the query (namespace, labelSelector, limit)"

// Truncate caps s at MaxOutputBytes, keeping its head, with a note.
func Truncate(s string) string { return Cut(s, "", DefaultHint) }

// Cut caps body plus trailer at MaxOutputBytes. The body is cut, at a
// line boundary where one is near, and the trailer (continue tokens,
// per-object errors) is always kept whole. hint says how to narrow the
// query.
func Cut(body, trailer, hint string) string {
	if len(body)+len(trailer) <= MaxOutputBytes {
		return body + trailer
	}
	note := fmt.Sprintf("\n… output truncated at %d bytes; %s.\n", MaxOutputBytes, hint)
	n := max(MaxOutputBytes-len(trailer)-len(note), 0)
	n = min(n, len(body))
	for n > 0 && !utf8.RuneStart(body[n]) {
		n--
	}
	if i := strings.LastIndexByte(body[:n], '\n'); i > n*3/4 {
		n = i
	}
	return body[:n] + note + trailer
}

// CutTail caps s at MaxOutputBytes keeping its end, for logs, where the
// newest lines matter most.
func CutTail(s, hint string) string {
	if len(s) <= MaxOutputBytes {
		return s
	}
	note := fmt.Sprintf("… earlier output dropped: showing the newest %d bytes; %s.\n", MaxOutputBytes, hint)
	n := len(s) - (MaxOutputBytes - len(note))
	for n < len(s) && !utf8.RuneStart(s[n]) {
		n++
	}
	if i := strings.IndexByte(s[n:], '\n'); i >= 0 && i < (len(s)-n)/4 {
		n += i + 1
	}
	return note + s[n:]
}

// NamedTargets resolves kubectl resource arguments that must name objects,
// as scale and rollout need.
func (c *Clusters) NamedTargets(ctx context.Context, contextName, resource, verb string) (*Backend, []Target, error) {
	b, targets, err := c.ResolveTargets(ctx, contextName, resource)
	if err != nil {
		return nil, nil, err
	}
	for _, t := range targets {
		if len(t.Names) == 0 {
			return nil, nil, fmt.Errorf("%w: %s needs object names, e.g. deploy/web or \"deployment web\"", ErrArgs, verb)
		}
	}
	return b, targets, nil
}

// Names returns the context names, default first.
func (c *Clusters) Names() []string {
	names := make([]string, 0, len(c.backends))
	for _, b := range c.backends {
		names = append(names, b.Name)
	}
	return names
}
