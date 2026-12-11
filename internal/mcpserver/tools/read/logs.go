package read

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/registry"
)

const (
	defaultMaxStreams = 5
)

const logsDescription = "Like `kubectl logs`: print container logs. resource is a pod name, `pod/NAME`, or a " +
	"workload such as `deploy/web`, `sts/db` or `job/migrate` (one of its pods is used, as kubectl does). " +
	"Use selector instead of resource for logs from every matching pod. Defaults to the last 200 lines."

// LogsInput is the logs tool's input.
type LogsInput struct {
	Context       string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource      string `json:"resource,omitempty" jsonschema:"pod name, pod/NAME, or TYPE/NAME of a workload"`
	Namespace     string `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	Selector      string `json:"selector,omitempty" jsonschema:"-l: logs from every pod matching this label selector"`
	Container     string `json:"container,omitempty" jsonschema:"-c: container name"`
	AllContainers bool   `json:"allContainers,omitempty" jsonschema:"--all-containers: every container in the pod(s)"`
	Previous      bool   `json:"previous,omitempty" jsonschema:"-p: the previous, terminated container instance"`
	Tail          int64  `json:"tail,omitempty" jsonschema:"--tail: lines from the end (default 200; -1 for all)"`
	Since         string `json:"since,omitempty" jsonschema:"--since: only newer logs, e.g. 10m or 1h"`
	Timestamps    bool   `json:"timestamps,omitempty" jsonschema:"--timestamps: prefix each line with its timestamp"`
	MaxLogStreams int    `json:"maxLogRequests,omitempty" jsonschema:"--max-log-requests: most pod/container streams to read (default 5)"`
}

// Logs is the logs tool: kubectl logs.
func (s *Tools) Logs(ctx context.Context, _ *mcp.CallToolRequest, in LogsInput) (*mcp.CallToolResult, any, error) {
	b, err := s.Clusters.Backend(ctx, in.Context)
	if err != nil {
		return nil, nil, err
	}
	podKind, ok := b.Catalog.Snapshot().Lookup(kube.PodsGVR)
	if !ok {
		return nil, nil, fmt.Errorf("context %q: pods are not served (yet)", b.Name)
	}
	ns := cmp.Or(in.Namespace, b.Namespace)
	var since time.Duration
	if in.Since != "" {
		if since, err = time.ParseDuration(in.Since); err != nil {
			return nil, nil, fmt.Errorf("since: %w", err)
		}
		if since < 0 {
			return nil, nil, fmt.Errorf("%w: since must not be negative", kube.ErrArgs)
		}
	}

	pods, note, err := s.logPods(ctx, b, podKind, ns, in)
	if err != nil {
		return nil, nil, err
	}
	streams, err := kube.LogStreams(pods, in.Container, in.AllContainers)
	if err != nil {
		return nil, nil, err
	}
	maxStreams := cmp.Or(in.MaxLogStreams, defaultMaxStreams)
	if len(streams) > maxStreams {
		return nil, nil, fmt.Errorf("%d log streams exceed maxLogRequests=%d; narrow the selector or raise maxLogRequests", len(streams), maxStreams)
	}

	var out strings.Builder
	out.WriteString(note)
	prefix := len(streams) > 1
	budget := max(kube.MaxOutputBytes/len(streams)-512, 1024) // room for notes and errors
	if prefix {
		budget = budget * 3 / 4 // room for the line labels
	}
	for _, st := range streams {
		body, cut, err := s.fetchLog(ctx, b, ns, st, in, since, budget)
		if err != nil {
			fmt.Fprintf(&out, "Error: pod/%s/%s: %v\n", st.Pod, st.Container, err)
			continue
		}
		if cut {
			fmt.Fprintf(&out, "… pod/%s/%s: earlier lines dropped, showing the newest %d bytes; %s.\n", st.Pod, st.Container, len(body), logHint)
		}
		writeLog(&out, body, prefix, "[pod/"+st.Pod+"/"+st.Container+"] ")
	}
	if out.Len() == 0 {
		out.WriteString("(no log lines)\n")
	}
	return tools.TextTail(out.String(), logHint), nil, nil
}

// logHint is how to narrow logs that were cut.
const logHint = "narrow with tail, since or container"

// logPods finds the pods to read, with a kubectl-style note when a
// workload was narrowed to one pod.
func (s *Tools) logPods(ctx context.Context, b *kube.Backend, podKind registry.Kind, ns string, in LogsInput) ([]unstructured.Unstructured, string, error) {
	switch {
	case in.Selector != "" && in.Resource != "":
		return nil, "", errors.New("give resource or selector, not both")
	case in.Selector != "":
		pods, err := kube.ListPods(ctx, b, podKind, ns, in.Selector)
		if err != nil {
			return nil, "", err
		}
		if len(pods) == 0 {
			return nil, "", fmt.Errorf("no pods match %q in namespace %s", in.Selector, ns)
		}
		return pods, "", nil
	case in.Resource == "":
		return nil, "", errors.New("resource or selector is required")
	}
	pod, note, err := s.Clusters.PodFor(ctx, b, podKind, ns, in.Resource)
	if err != nil {
		return nil, "", err
	}
	return []unstructured.Unstructured{*pod}, note, nil
}

// fetchLog reads a stream's log, keeping at most budget bytes from its
// end: the server's limitBytes would keep the oldest lines instead.
func (s *Tools) fetchLog(ctx context.Context, b *kube.Backend, ns string, st kube.LogStream, in LogsInput, since time.Duration, budget int) ([]byte, bool, error) {
	// The builder validates each path segment, so a namespace can't
	// smuggle in extra path elements.
	req := b.REST.Get().Prefix("api", "v1").Namespace(ns).Resource("pods").Name(st.Pod).SubResource("log").
		Param("container", st.Container)
	if tail := cmp.Or(in.Tail, kube.DefaultTailLines); tail > 0 {
		req = req.Param("tailLines", strconv.FormatInt(tail, 10))
	}
	if since > 0 {
		req = req.Param("sinceSeconds", strconv.FormatInt(max(1, int64(since.Seconds())), 10))
	}
	if in.Previous {
		req = req.Param("previous", "true")
	}
	if in.Timestamps {
		req = req.Param("timestamps", "true")
	}
	rc, err := req.Stream(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("logs: %w", b.Explain(err))
	}
	defer func() { _ = rc.Close() }() // a read-only stream: nothing to flush
	body, cut, err := kube.ReadTail(rc, budget)
	if err != nil {
		if len(body) == 0 {
			return nil, false, fmt.Errorf("logs: %w", b.Explain(err))
		}
		// Keep what arrived before the stream broke.
		body = fmt.Appendf(body, "\n… log stream ended early: %v\n", b.Explain(err))
	}
	return body, cut, nil
}

func writeLog(out *strings.Builder, body []byte, prefix bool, label string) {
	if !prefix {
		out.Write(body)
		if len(body) > 0 && body[len(body)-1] != '\n' {
			out.WriteByte('\n')
		}
		return
	}
	for line := range strings.Lines(string(body)) {
		out.WriteString(label + strings.TrimSuffix(line, "\n") + "\n")
	}
}

// ContainerLog returns the newest tail lines of one container's log, for
// tools that run a command and report what it printed.
func (s *Tools) ContainerLog(ctx context.Context, b *kube.Backend, ns, pod, container string, tail int64) (string, error) {
	body, _, err := s.fetchLog(ctx, b, ns, kube.LogStream{Pod: pod, Container: container}, LogsInput{Tail: tail}, 0, kube.MaxOutputBytes/2)
	return string(body), err
}
