package write

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/output"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/portforward"
)

const (
	maxForwards    = 20
	forwardTimeout = 30 * time.Second
)

const portForwardDescription = "Like `kubectl port-forward`: forward local ports on 127.0.0.1 to a pod, " +
	"`svc/NAME` or workload, in the background, so other tools on this machine can reach it. ports are " +
	"`8080:80`, `80` (same local port) or `:80` (any free local port); remote ports may be names. action " +
	"start (default) returns an id; list shows forwards; stop ends one, or all."

type portForwardInput struct {
	Context   string   `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Action    string   `json:"action,omitempty" jsonschema:"start (default), list or stop"`
	Resource  string   `json:"resource,omitempty" jsonschema:"start: pod name, pod/NAME, svc/NAME or TYPE/NAME of a workload"`
	Ports     []string `json:"ports,omitempty" jsonschema:"start: LOCAL:REMOTE, REMOTE or :REMOTE"`
	Namespace string   `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	ID        string   `json:"id,omitempty" jsonschema:"stop: the forward's id, or all"`
}

// forward is one running port forward.
type forward struct {
	id, context, target string
	seq                 int
	ports               []portforward.ForwardedPort
	started             time.Time
	cancel              context.CancelFunc
	done                chan struct{}
	err                 error // set before done closes
}

// forwards tracks the server's running port forwards.
type forwards struct {
	mu       sync.Mutex
	next     int
	reserved int // starts in progress, counted against maxForwards
	active   map[string]*forward
}

// reap forgets forwards that have ended, which no longer count toward
// maxForwards. The caller holds mu.
func (f *forwards) reap() {
	for id, fw := range f.active {
		select {
		case <-fw.done:
			delete(f.active, id)
		default:
		}
	}
}

func (s *Tools) portForward(ctx context.Context, _ *mcp.CallToolRequest, in portForwardInput) (*mcp.CallToolResult, any, error) {
	switch cmp.Or(in.Action, "start") {
	case "start":
		return s.startForward(ctx, in)
	case "list":
		return tools.Text(s.listForwards()), nil, nil
	case "stop":
		return s.stopForwards(in.ID)
	default:
		return nil, nil, fmt.Errorf("%w: action %q: want start, list or stop", kube.ErrArgs, in.Action)
	}
}

func (s *Tools) startForward(ctx context.Context, in portForwardInput) (*mcp.CallToolResult, any, error) {
	if len(in.Ports) == 0 || in.Resource == "" {
		return nil, nil, fmt.Errorf("%w: start needs resource and ports", kube.ErrArgs)
	}
	// Reserve a slot now, so concurrent starts can't overshoot the cap; it
	// is released when the forward is registered or the start fails.
	s.fwd.mu.Lock()
	s.fwd.reap()
	n := len(s.fwd.active) + s.fwd.reserved
	if n >= maxForwards {
		s.fwd.mu.Unlock()
		return nil, nil, fmt.Errorf("%d forwards are running; stop some first", n)
	}
	s.fwd.reserved++
	s.fwd.mu.Unlock()
	reserved := true
	defer func() {
		if reserved {
			s.fwd.mu.Lock()
			s.fwd.reserved--
			s.fwd.mu.Unlock()
		}
	}()
	// A service's selector leads to its pods, as a workload's does.
	b, pod, note, err := s.streamPod(ctx, in.Context, in.Namespace, in.Resource)
	if err != nil {
		return nil, nil, err
	}
	ports, err := s.resolvePorts(ctx, b, pod, in.Resource, in.Ports)
	if err != nil {
		return nil, nil, err
	}

	// The forward outlives this call; its lifetime is the server's or a stop.
	fctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	fw, err := s.streams.portForward(fctx, b, pod.GetNamespace(), pod.GetName(), ports)
	if err != nil {
		cancel()
		return nil, nil, err
	}
	f := &forward{context: b.Name, target: pod.GetNamespace() + "/" + pod.GetName(), started: s.Now(), cancel: cancel, done: make(chan struct{})}
	runErr := make(chan error, 1)
	go func() {
		err := fw.run()
		runErr <- err
		f.err = err
		close(f.done)
		cancel()
	}()
	select {
	case <-fw.ready:
	case err := <-runErr:
		return nil, nil, fmt.Errorf("port-forward to pod/%s: %w", pod.GetName(), cmp.Or(err, errors.New("stopped before it was ready")))
	case <-time.After(forwardTimeout):
		cancel()
		return nil, nil, fmt.Errorf("port-forward to pod/%s: not ready after %s", pod.GetName(), forwardTimeout)
	}
	if f.ports, err = fw.ports(); err != nil {
		cancel()
		return nil, nil, fmt.Errorf("port-forward: %w", err)
	}

	s.fwd.mu.Lock()
	s.fwd.reserved--
	reserved = false
	s.fwd.next++
	f.seq = s.fwd.next
	f.id = fmt.Sprintf("pf-%d", f.seq)
	if s.fwd.active == nil {
		s.fwd.active = map[string]*forward{}
	}
	s.fwd.active[f.id] = f
	s.fwd.mu.Unlock()

	var out strings.Builder
	out.WriteString(note)
	for _, p := range f.ports {
		fmt.Fprintf(&out, "Forwarding from 127.0.0.1:%d -> %d\n", p.Local, p.Remote)
	}
	fmt.Fprintf(&out, "id: %s (pod/%s); stop it with action stop\n", f.id, pod.GetName())
	return tools.Text(out.String()), nil, nil
}

var servicesGVR = schema.GroupVersionResource{Version: "v1", Resource: "services"}

// resolvePorts turns LOCAL:REMOTE specs into numeric ports, mapping a
// service's ports to its target ports and named ports to container ports.
func (s *Tools) resolvePorts(ctx context.Context, b *kube.Backend, pod *unstructured.Unstructured, resource string, specs []string) ([]string, error) {
	var svc *unstructured.Unstructured
	if kind, name, ok := strings.Cut(resource, "/"); ok && slices.Contains([]string{"svc", "service", "services"}, kind) {
		var err error
		if svc, err = b.Dynamic.Resource(servicesGVR).Namespace(pod.GetNamespace()).Get(ctx, name, metav1.GetOptions{}); err != nil {
			return nil, fmt.Errorf("service %s: %w", name, err)
		}
	}
	out := make([]string, 0, len(specs))
	for _, spec := range specs {
		local, remote, hasLocal := strings.Cut(spec, ":")
		if !hasLocal {
			local, remote = "", spec
		}
		port, err := remotePort(pod, svc, remote)
		if err != nil {
			return nil, err
		}
		switch {
		case !hasLocal && isNumber(remote):
			local = remote
		case !hasLocal:
			local = strconv.Itoa(port)
		case local == "":
			local = "0"
		}
		if !isNumber(local) {
			return nil, fmt.Errorf("%w: local port %q is not a number", kube.ErrArgs, local)
		}
		out = append(out, local+":"+strconv.Itoa(port))
	}
	return out, nil
}

func isNumber(s string) bool {
	n, err := strconv.Atoi(s)
	return err == nil && n >= 0 && n <= 65535
}

// remotePort resolves a remote port spec against the service (if any)
// and the pod's container ports.
func remotePort(pod, svc *unstructured.Unstructured, spec string) (int, error) {
	if svc != nil {
		ports, _, _ := unstructured.NestedSlice(svc.Object, "spec", "ports")
		for _, p := range ports {
			m, _ := p.(map[string]any)
			if fmt.Sprint(m["port"]) != spec && m["name"] != spec {
				continue
			}
			switch tp := m["targetPort"].(type) {
			case int64:
				return int(tp), nil
			case string:
				return containerPort(pod, tp)
			default:
				port, _ := m["port"].(int64)
				return int(port), nil
			}
		}
		return 0, fmt.Errorf("service %s has no port %s", svc.GetName(), spec)
	}
	if isNumber(spec) {
		n, _ := strconv.Atoi(spec)
		if n == 0 {
			return 0, fmt.Errorf("%w: remote port must not be 0", kube.ErrArgs)
		}
		return n, nil
	}
	return containerPort(pod, spec)
}

func containerPort(pod *unstructured.Unstructured, name string) (int, error) {
	if isNumber(name) {
		n, _ := strconv.Atoi(name)
		return n, nil
	}
	cs, _, _ := unstructured.NestedSlice(pod.Object, "spec", "containers")
	for _, c := range cs {
		m, _ := c.(map[string]any)
		ports, _ := m["ports"].([]any)
		for _, p := range ports {
			pm, _ := p.(map[string]any)
			if pm["name"] == name {
				n, _ := pm["containerPort"].(int64)
				return int(n), nil
			}
		}
	}
	return 0, fmt.Errorf("pod %s has no container port named %q", pod.GetName(), name)
}

func (s *Tools) listForwards() string {
	s.fwd.mu.Lock()
	defer s.fwd.mu.Unlock()
	if len(s.fwd.active) == 0 {
		return "No port forwards running.\n"
	}
	t := metav1.Table{ColumnDefinitions: []metav1.TableColumnDefinition{
		{Name: "ID"}, {Name: "Context"}, {Name: "Pod"}, {Name: "Ports"}, {Name: "Age"}, {Name: "Status"},
	}}
	all := slices.Collect(maps.Values(s.fwd.active))
	slices.SortFunc(all, func(a, b *forward) int { return cmp.Compare(a.seq, b.seq) })
	var ended []string
	for _, f := range all {
		ports := make([]string, 0, len(f.ports))
		for _, p := range f.ports {
			ports = append(ports, fmt.Sprintf("127.0.0.1:%d->%d", p.Local, p.Remote))
		}
		status := "running"
		select {
		case <-f.done:
			ended = append(ended, f.id)
			status = "stopped"
			if f.err != nil {
				status = "failed: " + f.err.Error()
			}
		default:
		}
		t.Rows = append(t.Rows, metav1.TableRow{Cells: []any{f.id, f.context, f.target, strings.Join(ports, ","), kube.Age(f.started, s.Now()), status}})
	}
	// Ended forwards are shown this once, then forgotten.
	for _, id := range ended {
		delete(s.fwd.active, id)
	}
	return output.Table(&t, output.TableOptions{})
}

func (s *Tools) stopForwards(id string) (*mcp.CallToolResult, any, error) {
	if id == "" {
		return nil, nil, fmt.Errorf("%w: stop needs id (or all)", kube.ErrArgs)
	}
	s.fwd.mu.Lock()
	var stop []*forward
	for fid, f := range s.fwd.active {
		if id == "all" || fid == id {
			stop = append(stop, f)
			delete(s.fwd.active, fid)
		}
	}
	s.fwd.mu.Unlock()
	if len(stop) == 0 {
		return nil, nil, fmt.Errorf("no port forward %q; list shows the running ones", id)
	}
	stopAll(stop)
	return tools.Text(fmt.Sprintf("stopped %d port forward(s)\n", len(stop))), nil, nil
}

func stopAll(fs []*forward) {
	for _, f := range fs {
		f.cancel()
	}
	for _, f := range fs {
		select {
		case <-f.done:
		case <-time.After(5 * time.Second):
		}
	}
}

// stopAllForwards stops every port forward; part of Server.Close.
func (s *Tools) stopAllForwards() {
	s.fwd.mu.Lock()
	all := make([]*forward, 0, len(s.fwd.active))
	for _, f := range s.fwd.active {
		all = append(all, f)
	}
	s.fwd.active = nil
	s.fwd.mu.Unlock()
	stopAll(all)
}
