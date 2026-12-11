// Command kubemcp serves Kubernetes clusters over the Model Context Protocol.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/client-go/openapi"

	"github.com/scrothers/kubemcp/internal/cluster"
	"github.com/scrothers/kubemcp/internal/mcpserver"
	"github.com/scrothers/kubemcp/internal/registry"
	"github.com/scrothers/kubemcp/internal/schema"
)

var version = "dev"

type config struct {
	kubeconfig    string
	contexts      []string
	toolPrefix    string
	revealSecrets bool
	allowWrite    writeFlag
	logLevel      slog.Level
	timeout       time.Duration
	showVersion   bool
}

func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "kubemcp:", err)
		os.Exit(2)
	}
	if cfg.showVersion {
		fmt.Println(version)
		return
	}
	if err := run(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "kubemcp:", err)
		os.Exit(1)
	}
}

func parseFlags(args []string) (config, error) {
	var cfg config
	fs := flag.NewFlagSet("kubemcp", flag.ContinueOnError)
	fs.StringVar(&cfg.kubeconfig, "kubeconfig", "", "kubeconfig path (default: $KUBECONFIG or ~/.kube/config)")
	fs.Func("context", "kubeconfig context to serve; repeatable (default: current context)", func(s string) error {
		cfg.contexts = append(cfg.contexts, s)
		return nil
	})
	fs.StringVar(&cfg.toolPrefix, "tool-prefix", "", "prefix for every tool name, for MCP clients that don't namespace tools by server (e.g. k8s_)")
	fs.BoolVar(&cfg.revealSecrets, "reveal-secrets", false, "return Secret data instead of redacting it")
	fs.Var(&cfg.allowWrite, "allow-write", "enable tools that change cluster state; alone for every context, or =PATTERN (repeatable, comma-separated; * and ? wildcards, e.g. dev-*) for matching contexts only")
	fs.DurationVar(&cfg.timeout, "request-timeout", cluster.DefaultRequestTimeout, "bound on each API request, like kubectl's (watches, exec, cp and port-forward excepted); 0 means none")
	fs.TextVar(&cfg.logLevel, "log-level", slog.LevelInfo, "log level: debug, info, warn, error")
	fs.BoolVar(&cfg.showVersion, "version", false, "print the version and exit")
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	// Fail closed: a stray argument means the command line isn't what the
	// operator meant, and silently ignoring it could widen write access.
	if fs.NArg() > 0 {
		first := fs.Arg(0)
		if i := len(args) - fs.NArg(); i > 0 && (args[i-1] == "--allow-write" || args[i-1] == "-allow-write") {
			return config{}, fmt.Errorf("unexpected argument %q after bare --allow-write, which then allows writes to every context; use --allow-write=%s to limit it to matching contexts", first, first)
		}
		return config{}, fmt.Errorf("unexpected argument %q", first)
	}
	return cfg, nil
}

// defaultConnectWait bounds how long startup waits for the default context
// before serving, so a client's initialize timeout isn't spent on an
// unreachable cluster. Discovery keeps going in the background.
const defaultConnectWait = 5 * time.Second

func run(cfg config) error {
	// Logs go to stderr: stdout carries the MCP protocol.
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.logLevel})))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Credential plugins write to stderr: keep the recent output to quote
	// when one fails. Logs keep the real stderr, taken above.
	plugins := cluster.NewStderrTail()
	restore, err := plugins.Capture()
	if err != nil {
		return err
	}
	defer restore()

	clusters, err := cluster.Load(cluster.WithKubeconfig(cfg.kubeconfig), cluster.WithContexts(cfg.contexts...), cluster.WithRequestTimeout(cfg.timeout))
	if err != nil {
		return err
	}

	// Cancel, then wait: background loops run until ctx ends. (Two separate
	// defers would run in the reverse order and wait forever.)
	ctx, cancel := context.WithCancel(ctx)
	// Backends start lazily, possibly while we shut down: the guard stops
	// a late wg.Go from racing wg.Wait.
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		closing bool
	)
	defer func() {
		mu.Lock()
		closing = true
		mu.Unlock()
		cancel()
		wg.Wait()
	}()

	// Every context gets its clients now, which contacts nothing; each
	// starts discovering on first use. Only the default connects at startup.
	backends := make([]*mcpserver.Backend, 0, len(clusters.All()))
	for _, c := range clusters.All() {
		reg := registry.New(c.Name, c.Discovery, c.Dynamic, registry.WithSyncTimeout(cmp.Or(c.Timeout, registry.DefaultSyncTimeout)), registry.WithMetadata(c.Metadata))
		backends = append(backends, &mcpserver.Backend{
			Name: c.Name, Namespace: c.Namespace, Timeout: c.Timeout, PluginOutput: plugins.Since, Dynamic: c.Dynamic, REST: c.REST(), Catalog: reg,
			Schemas: schema.New(openapi.NewClientWithContext(c.REST())), Config: c.Config,
			Start: func() {
				mu.Lock()
				defer mu.Unlock()
				if closing {
					return
				}
				wg.Go(func() {
					if err := reg.Run(ctx); err != nil {
						slog.Error("registry stopped", "context", c.Name, "err", err)
					}
				})
			},
		})
	}
	if w := cfg.allowWrite.set; len(w) > 0 && !slices.ContainsFunc(clusters.Names(), w.Match) {
		slog.Warn("--allow-write matches no served context; every context is read-only", "patterns", w.String(), "contexts", clusters.Names())
	}
	// Connect starts discovery under ctx, not under this bounded wait, so it
	// carries on in the background if the wait runs out.
	waitCtx, waitCancel := context.WithTimeout(ctx, defaultConnectWait)
	err = backends[0].Connect(waitCtx)
	waitCancel()
	if err != nil {
		slog.Warn("default context not connected yet; serving anyway", "err", err)
	}

	srv, err := mcpserver.New(backends, mcpserver.WithVersion(version), mcpserver.WithRevealSecrets(cfg.revealSecrets), mcpserver.WithToolPrefix(cfg.toolPrefix), mcpserver.WithWritable(cfg.allowWrite.set))
	if err != nil {
		return err
	}
	defer srv.Close() // stops port forwards and resource watches

	slog.Info("serving over stdio", "contexts", clusters.Names(), "version", version)
	if err := srv.MCP().Run(ctx, &mcp.StdioTransport{}); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}
