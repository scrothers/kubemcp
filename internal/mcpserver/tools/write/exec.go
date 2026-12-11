package write

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilexec "k8s.io/client-go/util/exec"
)

const (
	defaultExecTimeout = time.Minute
	maxExecTimeout     = 10 * time.Minute
	maxExecOutput      = 128 << 10
)

const execDescription = "Like `kubectl exec POD -- COMMAND`: run a command in a container and return its stdout, " +
	"stderr and exit code. Non-interactive (no TTY); stdin passes input. resource is a pod name, `pod/NAME`, or a " +
	"workload such as `deploy/web` (one of its pods is used). command is an argv list: wrap shell syntax as " +
	"[\"sh\", \"-c\", \"...\"]."

type execInput struct {
	Context   string   `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource  string   `json:"resource" jsonschema:"pod name, pod/NAME, or TYPE/NAME of a workload"`
	Command   []string `json:"command" jsonschema:"the command and its arguments"`
	Namespace string   `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	Container string   `json:"container,omitempty" jsonschema:"-c: container name"`
	Stdin     string   `json:"stdin,omitempty" jsonschema:"-i: text to pass on the command's stdin"`
	Timeout   string   `json:"timeout,omitempty" jsonschema:"stop waiting for the command after this long; it may keep running in the container (default 1m, at most 10m)"`
}

func (s *Tools) exec(ctx context.Context, req *mcp.CallToolRequest, in execInput) (*mcp.CallToolResult, any, error) {
	if len(in.Command) == 0 {
		return nil, nil, fmt.Errorf("%w: command is required", kube.ErrArgs)
	}
	timeout, err := boundedDuration(in.Timeout, defaultExecTimeout, maxExecTimeout)
	if err != nil {
		return nil, nil, err
	}
	b, target, note, err := s.containerTarget(ctx, in.Context, in.Namespace, in.Resource, in.Container)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var stdin io.Reader
	if in.Stdin != "" {
		stdin = strings.NewReader(in.Stdin)
	}
	stdout, stderr := &cappedBuffer{limit: maxExecOutput}, &cappedBuffer{limit: maxExecOutput}
	target.command = in.Command
	prog := tools.NewProgress(req, timeout)
	stop := prog.Heartbeat(ctx, s.Poll, func() string {
		return fmt.Sprintf("running %s in pod/%s (%s)", in.Command[0], target.pod, prog.Elapsed().Round(time.Second))
	})
	runErr := s.streams.exec(ctx, b, target, stdin, stdout, stderr)
	stop()

	code := 0
	var exitErr utilexec.ExitError
	switch {
	case errors.As(runErr, &exitErr):
		code = exitErr.ExitStatus()
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return nil, nil, fmt.Errorf("command still running after %s; gave up waiting, but the process may still be running in the container", timeout)
	case runErr != nil:
		return nil, nil, fmt.Errorf("exec in pod/%s/%s: %w", target.pod, target.container, runErr)
	}

	var out strings.Builder
	out.WriteString(note)
	if o := stdout.String(); o != "" {
		out.WriteString(o)
		if !strings.HasSuffix(o, "\n") {
			out.WriteByte('\n')
		}
	}
	if e := stderr.String(); e != "" {
		out.WriteString("--- stderr ---\n" + e)
		if !strings.HasSuffix(e, "\n") {
			out.WriteByte('\n')
		}
	}
	fmt.Fprintf(&out, "--- exit code %d ---\n", code)
	res := tools.Text(out.String())
	res.IsError = code != 0
	return res, nil, nil
}

// containerTarget resolves a pod (or workload) and container the way
// kubectl exec does.
func (s *Tools) containerTarget(ctx context.Context, contextName, namespace, resource, container string) (*kube.Backend, execRequest, string, error) {
	b, pod, note, err := s.streamPod(ctx, contextName, namespace, resource)
	if err != nil {
		return nil, execRequest{}, "", err
	}
	streams, err := kube.LogStreams([]unstructured.Unstructured{*pod}, container, false)
	if err != nil {
		return nil, execRequest{}, "", err
	}
	return b, execRequest{namespace: pod.GetNamespace(), pod: pod.GetName(), container: streams[0].Container}, note, nil
}

// streamPod resolves the running pod a stream (exec, cp, port-forward)
// goes to.
func (s *Tools) streamPod(ctx context.Context, contextName, namespace, resource string) (*kube.Backend, *unstructured.Unstructured, string, error) {
	b, err := s.Clusters.Backend(ctx, contextName)
	if err != nil {
		return nil, nil, "", err
	}
	if b.Config == nil {
		return nil, nil, "", errNoStreams
	}
	podKind, err := kube.ServedPods(b)
	if err != nil {
		return nil, nil, "", err
	}
	ns := cmp.Or(namespace, b.Namespace)
	pod, note, err := s.Clusters.PodFor(ctx, b, podKind, ns, resource)
	if err != nil {
		return nil, nil, "", err
	}
	if phase, _, _ := unstructured.NestedString(pod.Object, "status", "phase"); phase == "Succeeded" || phase == "Failed" {
		return nil, nil, "", fmt.Errorf("pod %s has completed (phase %s)", pod.GetName(), phase)
	}
	if pod.GetNamespace() == "" {
		pod.SetNamespace(ns)
	}
	return b, pod, note, nil
}

// boundedDuration parses an optional duration, applying a default and cap.
func boundedDuration(s string, def, limit time.Duration) (time.Duration, error) {
	if s == "" {
		return def, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("%w: timeout: %w", kube.ErrArgs, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%w: timeout must be positive", kube.ErrArgs)
	}
	return min(d, limit), nil
}
