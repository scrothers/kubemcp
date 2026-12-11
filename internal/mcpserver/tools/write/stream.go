package write

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"k8s.io/client-go/tools/portforward"
	"k8s.io/client-go/tools/remotecommand"
	"k8s.io/client-go/transport/spdy"
	"k8s.io/streaming/pkg/httpstream"
)

// errNoStreams reports a backend built without a rest.Config.
var errNoStreams = errors.New("this context has no client config for streaming (exec, cp, port-forward)")

// execRequest is one command to run in a container.
type execRequest struct {
	namespace, pod, container string
	command                   []string
}

// streamer runs commands in containers and forwards ports to pods. The
// default goes through the API server; tests substitute a fake.
type streamer interface {
	exec(ctx context.Context, b *kube.Backend, r execRequest, stdin io.Reader, stdout, stderr io.Writer) error
	// portForward prepares a forward of ports ("LOCAL:REMOTE") to a pod on
	// 127.0.0.1. It forwards until ctx ends or the connection fails.
	portForward(ctx context.Context, b *kube.Backend, namespace, pod string, ports []string) (forwarding, error)
}

// forwarding is a prepared port forward.
type forwarding struct {
	ready <-chan struct{}                             // closed once listening
	ports func() ([]portforward.ForwardedPort, error) // actual ports, after ready
	run   func() error                                // forwards until stopped or failed
}

func (apiStreamer) portForward(ctx context.Context, b *kube.Backend, namespace, pod string, ports []string) (forwarding, error) {
	if b.Config == nil {
		return forwarding{}, errNoStreams
	}
	u := b.REST.Post().AbsPath("/api/v1/namespaces/" + namespace + "/pods/" + pod + "/portforward").URL()
	rt, upgrader, err := spdy.RoundTripperFor(b.Config)
	if err != nil {
		return forwarding{}, fmt.Errorf("port-forward: %w", err)
	}
	spdyDialer := spdy.NewDialerForStreaming(upgrader, &http.Client{Transport: rt}, http.MethodPost, u)
	wsDialer, err := portforward.NewSPDYOverWebsocketDialerForStreaming(u, b.Config)
	if err != nil {
		return forwarding{}, fmt.Errorf("port-forward: %w", err)
	}
	dialer := portforward.NewFallbackDialerForStreaming(wsDialer, spdyDialer, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})
	ready := make(chan struct{})
	pf, err := portforward.NewOnAddressesForStreamingWithContext(ctx, dialer, []string{"127.0.0.1"}, ports, ready, io.Discard, io.Discard)
	if err != nil {
		return forwarding{}, fmt.Errorf("port-forward: %w", err)
	}
	return forwarding{ready: ready, ports: pf.GetPorts, run: pf.ForwardPorts}, nil
}

// apiStreamer execs through the API server, over WebSocket with a SPDY
// fallback, as kubectl does.
type apiStreamer struct{}

func (apiStreamer) exec(ctx context.Context, b *kube.Backend, r execRequest, stdin io.Reader, stdout, stderr io.Writer) error {
	if b.Config == nil {
		return errNoStreams
	}
	req := b.REST.Post().AbsPath("/api/v1/namespaces/"+r.namespace+"/pods/"+r.pod+"/exec").
		Param("container", r.container).Param("stdout", "true").Param("stderr", "true")
	if stdin != nil {
		req = req.Param("stdin", "true")
	}
	for _, c := range r.command {
		req = req.Param("command", c)
	}
	u := req.URL()
	ws, err := remotecommand.NewWebSocketExecutor(b.Config, "GET", u.String())
	if err != nil {
		return fmt.Errorf("exec: %w", err)
	}
	spdy, err := remotecommand.NewSPDYExecutor(b.Config, "POST", u)
	if err != nil {
		return fmt.Errorf("exec: %w", err)
	}
	ex, err := remotecommand.NewFallbackExecutor(ws, spdy, func(err error) bool {
		return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
	})
	if err != nil {
		return fmt.Errorf("exec: %w", err)
	}
	return ex.StreamWithContext(ctx, remotecommand.StreamOptions{Stdin: stdin, Stdout: stdout, Stderr: stderr})
}

// cappedBuffer keeps the first limit bytes written and counts the rest,
// so a chatty command can't exhaust memory or the response.
type cappedBuffer struct {
	buf     bytes.Buffer
	limit   int
	dropped int64
}

func (c *cappedBuffer) Write(p []byte) (int, error) {
	room := c.limit - c.buf.Len()
	if room >= len(p) {
		return c.buf.Write(p)
	}
	if room > 0 {
		c.buf.Write(p[:room])
	}
	c.dropped += int64(len(p) - max(room, 0))
	return len(p), nil
}

func (c *cappedBuffer) String() string {
	if c.dropped == 0 {
		return c.buf.String()
	}
	return c.buf.String() + fmt.Sprintf("\n… %d more bytes not shown\n", c.dropped)
}
