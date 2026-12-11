package resources

import (
	"context"
	"log/slog"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
)

// defaultRetry is the first delay before rewatching after a watch fails.
const defaultRetry = 2 * time.Second

// ChangesFunc renders the changes timeline of a namespace over a window,
// as the changes tool does. The tools package can't be imported here, so
// whoever assembles the server supplies it.
type ChangesFunc func(ctx context.Context, contextName, namespace, since string) (string, error)

// Server serves cluster objects as k8s:// resources and watches the ones
// clients subscribe to.
type Server struct {
	Clusters *kube.Clusters
	// Changes renders the changes timeline resource. If nil, the resource
	// isn't offered.
	Changes ChangesFunc
	// RevealSecrets returns Secret data unredacted.
	RevealSecrets bool
	// Now is the clock for rendering ages.
	Now func() time.Time
	// Poll is the first delay before rewatching after a watch fails; it
	// doubles up to a cap.
	Poll time.Duration
	Log  *slog.Logger

	mcp   *mcp.Server
	watch watches
}

// New returns resources over clusters with the real clock.
func New(clusters *kube.Clusters) *Server {
	return &Server{
		Clusters: clusters,
		Now:      time.Now,
		Poll:     defaultRetry,
		Log:      slog.Default(),
		watch: watches{
			active:   map[string]*uriWatch{},
			subs:     map[string]map[*mcp.ServerSession]struct{}{},
			sessions: map[*mcp.ServerSession]struct{}{},
			debounce: defaultDebounce,
		},
	}
}

// Close stops every watch.
func (s *Server) Close() { s.stopWatches() }
