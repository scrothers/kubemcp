package mcpserver

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/glob"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/prompts"
	"github.com/scrothers/kubemcp/internal/mcpserver/resources"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools/read"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools/write"
)

// ErrNoBackends is returned by New when given no clusters to serve.
var ErrNoBackends = kube.ErrNoBackends

// Backend is one served cluster.
type Backend = kube.Backend

// Catalog is the view of a registry the server needs.
type Catalog = kube.Catalog

// FieldManager is the server-side apply field manager kubemcp writes as.
const FieldManager = tools.FieldManager

// SchemaSource looks up a kind's OpenAPI schema.
type SchemaSource = kube.SchemaSource

// Server is the kubemcp MCP server.
type Server struct {
	tools.Base

	read      *read.Tools
	write     *write.Tools // nil unless allowWrite
	resources *resources.Server
	prompts   *prompts.Server

	mcp        *mcp.Server
	log        *slog.Logger
	version    string
	allowWrite bool
	writable   glob.Set
}

// Option configures a Server.
type Option func(*Server)

// WithLogger sets the logger. The default is slog.Default().
func WithLogger(l *slog.Logger) Option { return func(s *Server) { s.log = l } }

// WithVersion sets the version reported to MCP clients.
func WithVersion(v string) Option { return func(s *Server) { s.version = v } }

// WithRevealSecrets returns Secret data unredacted.
func WithRevealSecrets(reveal bool) Option { return func(s *Server) { s.RevealSecrets = reveal } }

// WithAllowWrite registers the tools that change cluster state, for every
// served context.
func WithAllowWrite(allow bool) Option {
	return func(s *Server) {
		s.writable = nil
		if allow {
			s.writable = glob.Set{glob.MustCompile("*")}
		}
	}
}

// WithWritable registers the tools that change cluster state, for the
// contexts matching patterns; the others stay read-only. An empty set
// registers none.
func WithWritable(patterns glob.Set) Option { return func(s *Server) { s.writable = patterns } }

// WithToolPrefix prepends prefix to every tool name, for MCP clients that
// don't namespace tools by server.
func WithToolPrefix(prefix string) Option { return func(s *Server) { s.Prefix = prefix } }

// New builds a server over backends. The first backend is the default.
func New(backends []*Backend, opts ...Option) (*Server, error) {
	clusters, err := kube.NewClusters(backends)
	if err != nil {
		return nil, fmt.Errorf("mcpserver: %w", err)
	}
	s := &Server{
		Base:    tools.NewBase(clusters),
		log:     slog.Default(),
		version: "dev",
	}
	for _, opt := range opts {
		opt(s)
	}
	clusters.SetWritable(s.writable)
	s.allowWrite = len(s.writable) > 0
	s.read = read.New(&s.Base)
	s.prompts = prompts.New(s.read)
	s.resources = resources.New(clusters)
	s.resources.RevealSecrets, s.resources.Log = s.RevealSecrets, s.log
	s.resources.Changes = s.read.ChangesReport
	s.mcp = mcp.NewServer(
		implementation(s.version),
		&mcp.ServerOptions{
			Logger:       s.log,
			Instructions: s.instructions(),
			// Empty, rather than the SDK default of logging only: kubemcp
			// doesn't use MCP logging (deprecated by SEP-2577). The other
			// capabilities are inferred from what is registered.
			Capabilities:       &mcp.ServerCapabilities{},
			CompletionHandler:  s.complete,
			SubscribeHandler:   s.resources.Subscribe,
			UnsubscribeHandler: s.resources.Unsubscribe,
			// Everything served comes from the user's kubeconfig and
			// credentials: never let intermediaries share it.
			SetCacheable: func(_ context.Context, _ mcp.Request, c *mcp.Cacheable) { c.CacheScope = "private" },
		},
	)
	s.addReadTools()
	s.resources.Register(s.mcp)
	s.prompts.Register(s.mcp)
	if s.allowWrite {
		s.write = write.New(&s.Base, s.read)
		s.write.Register(s.mcp)
	}
	return s, nil
}

// Close stops the server's background work: port forwards and resource
// watches. Call it when the server shuts down.
func (s *Server) Close() {
	if s.write != nil {
		s.write.Close()
	}
	s.resources.Close()
}

// MCP returns the underlying MCP server, for connecting transports.
func (s *Server) MCP() *mcp.Server { return s.mcp }

func (s *Server) instructions() string {
	p := s.Prefix
	mode := "Read-only: mutating tools are disabled."
	if s.allowWrite {
		mode = "Write tools are enabled (apply, create, patch, label, annotate, delete, scale, rollout restart/undo/pause/resume, " +
			"exec, cp, port_forward, debug, cordon, uncordon, drain). Every object write is preflighted (RBAC check, server " +
			"dry run, and its blast radius: pods restarted, PodDisruptionBudgets, Services losing endpoints, HPA or GitOps " +
			"controllers that would revert it) and asks the user to confirm; dryRun: true returns that report without " +
			"writing or asking. " + p + "debug adds an ephemeral container to a pod whose image has no shell; " +
			"then " + p + "exec into it by container name."
		if s.Clusters.Partial() {
			mode += " Writes are allowed only to contexts matching " + s.writable.String() +
				"; contexts marked (read-only) refuse them, though dryRun works on every context."
		}
	}
	return "kubemcp serves Kubernetes clusters through tools that mirror kubectl commands, " +
		"flags and output. For triage start with " + p + "diagnose (ranked causes for an unhealthy object), " + p +
		"trace (why traffic doesn't reach a Service or pod) and " + p + "changes (what changed recently, and who changed it). " +
		"Every tool takes an optional \"context\" (kubeconfig context; served: " +
		s.Clusters.ContextList() + "). Resources are named as in kubectl: pods, po, deploy/web, " +
		"pods,svc, deployments.apps, Certificate.cert-manager.io. CRDs work as soon as the " +
		"API server serves them; use " + p + "api_resources and " + p +
		"explain to learn what a cluster serves. " + p + "get -o jsonpath=... or custom-columns=... returns just the " +
		"fields you need; " + p + "describe shows what an object owns (a Deployment's ReplicaSets and pods, what an " +
		"operator created). " + p + "auth_can_i and " + p + "auth_whoami show what your credentials may do. " +
		"Objects are also resources at k8s://CONTEXT plus their " +
		"API path (k8s://CONTEXT/apis/apps/v1/namespaces/NS/deployments/NAME); describe prints each " +
		"object's URI. Only the default context connects at startup; others connect on first use. " +
		"k8s://CONTEXT reports a context's status (state, last error, API groups failing discovery); " +
		"k8s://CONTEXT/crds/KIND is the full CustomResourceDefinition behind a CRD kind; and " +
		p + "connect connects one and reports the same. Output is capped at 256 KiB: continue tokens and " +
		"per-object errors are always kept, and logs keep their newest lines; narrow with namespace, labelSelector or " +
		"limit. API warnings (e.g. deprecated versions) are appended to results as \"Warning:\" lines. Errors say why and " +
		"what to do: unreachable clusters, throttling, RBAC denials, expired logins and failing credential plugins " +
		"(with the plugin's own output). " + mode
}

func (s *Server) addReadTools() {
	s.read.Register(s.mcp)
	if !s.allowWrite {
		s.read.RegisterRollout(s.mcp, nil)
	}
}
