package write

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/scrothers/kubemcp/internal/impact"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

const debugDescription = "Like `kubectl debug POD --image=IMAGE --target=CONTAINER`: add an ephemeral debug " +
	"container to a running pod, for images with no shell or tools (distroless, scratch) where exec fails. " +
	"It shares the target container's process namespace, so ps, /proc/1/root and network tools see the app. " +
	"By default it runs `sleep 3600`; then run commands in it with exec, container set to the name this returns. " +
	"Give command to run something once instead: debug waits for it and returns its output. Ephemeral " +
	"containers can't be removed or restarted; each call adds a new one. profile sets the security context " +
	"as kubectl's --profile does (general adds SYS_PTRACE; sysadmin is privileged and asks for confirmation). " +
	"Debugging a node (kubectl debug node/X) is not supported."

// Debug defaults and limits.
const (
	defaultDebugImage   = "busybox:1.37"
	defaultDebugTimeout = time.Minute
	maxDebugTimeout     = 5 * time.Minute
	debugLogLines       = 500
)

type debugInput struct {
	Context   string   `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource  string   `json:"resource" jsonschema:"the pod: NAME, pod/NAME, or a workload such as deploy/web (its first pod)"`
	Namespace string   `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	Image     string   `json:"image,omitempty" jsonschema:"--image: the debug container's image (default busybox:1.37)"`
	Target    string   `json:"target,omitempty" jsonschema:"--target: the container whose process namespace to share (default the pod's default container)"`
	Name      string   `json:"name,omitempty" jsonschema:"--container: the debug container's name (default debugger-XXXXX)"`
	Command   []string `json:"command,omitempty" jsonschema:"command and arguments to run once, e.g. [\"sh\",\"-c\",\"ls /proc/1/root\"]; omit to start a container exec can use"`
	Profile   string   `json:"profile,omitempty" jsonschema:"--profile: general (default), baseline, restricted, netadmin or sysadmin"`
	Timeout   string   `json:"timeout,omitempty" jsonschema:"how long to wait for the container to start, or for command to finish (default 1m, max 5m)"`
	Confirm   bool     `json:"confirm,omitempty" jsonschema:"set after the user approves a privileged (sysadmin) debug container, for clients without confirmation prompts"`
}

func (in debugInput) writeContext() (string, bool) { return in.Context, true }

// debugProfiles are kubectl debug's security profiles for an ephemeral
// container: the securityContext each sets.
var debugProfiles = map[string]map[string]any{
	"general":  {"capabilities": map[string]any{"add": []any{"SYS_PTRACE"}}},
	"baseline": nil,
	"restricted": {
		"runAsNonRoot":             true,
		"allowPrivilegeEscalation": false,
		"capabilities":             map[string]any{"drop": []any{"ALL"}},
		"seccompProfile":           map[string]any{"type": "RuntimeDefault"},
	},
	"netadmin": {"capabilities": map[string]any{"add": []any{"NET_ADMIN", "NET_RAW"}}},
	"sysadmin": {"privileged": true},
}

// failedWaiting are container waiting reasons that won't resolve by
// waiting longer.
var failedWaiting = []string{"ErrImagePull", "ImagePullBackOff", "InvalidImageName", "CreateContainerError", "CreateContainerConfigError", "RunContainerError", "ErrImageNeverPull"}

func (s *Tools) debug(ctx context.Context, req *mcp.CallToolRequest, in debugInput) (*mcp.CallToolResult, any, error) {
	profile := cmp.Or(in.Profile, "general")
	secCtx, ok := debugProfiles[profile]
	if !ok {
		return nil, nil, fmt.Errorf("%w: profile %q: want general, baseline, restricted, netadmin or sysadmin", kube.ErrArgs, in.Profile)
	}
	wait, err := boundedDuration(in.Timeout, defaultDebugTimeout, maxDebugTimeout)
	if err != nil {
		return nil, nil, err
	}
	b, err := s.Clusters.Backend(ctx, in.Context)
	if err != nil {
		return nil, nil, err
	}
	podKind, err := kube.ServedPods(b)
	if err != nil {
		return nil, nil, err
	}
	if !slices.Contains(podKind.Subresources, "ephemeralcontainers") {
		return nil, nil, fmt.Errorf("context %q: the API server doesn't serve pods/ephemeralcontainers (Kubernetes 1.25 or newer is needed)", b.Name)
	}
	ns := cmp.Or(in.Namespace, b.Namespace)
	pod, note, err := s.Clusters.PodFor(ctx, b, podKind, ns, in.Resource)
	if err != nil {
		return nil, nil, err
	}
	if phase, _, _ := unstructured.NestedString(pod.Object, "status", "phase"); phase == "Succeeded" || phase == "Failed" {
		return nil, nil, fmt.Errorf("pod %s has completed (phase %s); ephemeral containers need a running pod", pod.GetName(), phase)
	}
	ns = cmp.Or(pod.GetNamespace(), ns)
	target, err := debugTarget(pod, in.Target)
	if err != nil {
		return nil, nil, err
	}
	name := in.Name
	if name == "" {
		name = "debugger-" + strings.ToLower(rand.Text()[:5])
	}
	if slices.Contains(kube.ContainerNames(pod), name) || slices.Contains(kube.EphemeralContainerNames(pod), name) {
		return nil, nil, fmt.Errorf("%w: pod %s already has a container named %q", kube.ErrArgs, pod.GetName(), name)
	}
	body, err := json.Marshal(map[string]any{"spec": map[string]any{"ephemeralContainers": []any{debugContainer(in, name, target, secCtx)}}})
	if err != nil {
		return nil, nil, fmt.Errorf("debug: %w", err)
	}
	q := kube.Query{Backend: b, Kind: podKind, Namespace: ns, Name: pod.GetName()}
	patch := func(dryRun bool) error {
		_, err := q.Client().Patch(ctx, q.Name, types.StrategicMergePatchType, body, patchOptions(dryRun), "ephemeralcontainers")
		return err
	}

	pf := s.newPreflight(b)
	if err := pf.checkAccess(ctx, []access{{verb: "patch", sub: "ephemeralcontainers", q: q}}); err != nil {
		return nil, nil, err
	}
	if err := patch(true); err != nil {
		return nil, nil, fmt.Errorf("the server-side dry run was rejected, so nothing was changed:\n  %w", q.WrapErr(err))
	}
	pf.add(debugFindings(profile, pod.GetName()))
	// The prompt leaves out a generated name: it is keyed by its text, which must not change when the client calls again with the answer.
	// It does name the image, target and command, so an approval can't be reused for a different payload.
	run := "sleep 3600"
	if len(in.Command) > 0 {
		run = fmt.Sprintf("%q", in.Command)
	}
	headline := fmt.Sprintf("Add a %s debug container (image %s, sharing the process namespace of container %s, running %s) to pod %s in namespace %s (context %s)?",
		profile, cmp.Or(in.Image, defaultDebugImage), target, run, pod.GetName(), ns, b.Name)
	if proceed, ask, err := s.confirm(req, pf.message(headline, nil, nil), nil, in.Confirm); !proceed {
		return ask, nil, err
	}
	if err := patch(false); err != nil {
		return nil, nil, q.WrapErr(err)
	}
	res, _, err := s.awaitDebug(ctx, req, q, name, target, len(in.Command) > 0, wait, note)
	if res != nil {
		pf.appendTo(res)
	}
	return res, nil, err
}

// debugContainer is the ephemeral container the patch adds.
func debugContainer(in debugInput, name, target string, secCtx map[string]any) map[string]any {
	container := map[string]any{
		"name":                     name,
		"image":                    cmp.Or(in.Image, defaultDebugImage),
		"targetContainerName":      target,
		"terminationMessagePolicy": "File",
		"command":                  []string{"sleep", "3600"},
	}
	if len(in.Command) > 0 {
		container["command"] = in.Command
	}
	if secCtx != nil {
		container["securityContext"] = secCtx
	}
	return container
}

// debugFindings says what an ephemeral container of a profile adds to a pod.
func debugFindings(profile, pod string) []impact.Finding {
	fs := []impact.Finding{{Level: impact.Info, Text: "ephemeral containers can't be removed or restarted: it stays in pod " + pod + " until the pod is deleted"}}
	switch profile {
	case "sysadmin":
		fs = append(fs, impact.Finding{Level: impact.Risk, Text: "privileged container: it has full access to the node"})
	case "netadmin":
		fs = append(fs, impact.Finding{Level: impact.Warn, Text: "NET_ADMIN and NET_RAW let it reconfigure the pod's network"})
	}
	return fs
}

// debugTarget picks the container whose process namespace a debug
// container shares: the one asked for, or the pod's default container.
func debugTarget(pod *unstructured.Unstructured, target string) (string, error) {
	regular := containerNamesOf(pod, "containers")
	if target != "" {
		if !slices.Contains(regular, target) {
			return "", fmt.Errorf("%w: target %q is not a container of pod %s; choose one of %v", kube.ErrArgs, target, pod.GetName(), regular)
		}
		return target, nil
	}
	if def := pod.GetAnnotations()["kubectl.kubernetes.io/default-container"]; slices.Contains(regular, def) {
		return def, nil
	}
	if len(regular) == 0 {
		return "", fmt.Errorf("pod %s has no containers", pod.GetName())
	}
	return regular[0], nil
}

func containerNamesOf(pod *unstructured.Unstructured, field string) []string {
	var names []string
	cs, _, _ := unstructured.NestedSlice(pod.Object, "spec", field)
	for _, c := range cs {
		if m, ok := c.(map[string]any); ok {
			if n, _ := m["name"].(string); n != "" {
				names = append(names, n)
			}
		}
	}
	return names
}

// awaitDebug waits for a new debug container to run (or, with a command,
// to finish) and reports how to use it.
func (s *Tools) awaitDebug(ctx context.Context, req *mcp.CallToolRequest, q kube.Query, name, target string, once bool, wait time.Duration, note string) (*mcp.CallToolResult, any, error) {
	prog := tools.NewProgress(req, wait)
	deadline := time.Now().Add(wait)
	ticker := time.NewTicker(s.Poll)
	defer ticker.Stop()
	header := fmt.Sprintf("%sEphemeral container %q added to pod/%s (target %s).\n", note, name, q.Name, target)
	for {
		pod, err := q.Get(ctx)
		if err != nil && !kube.Transient(err) {
			return nil, nil, err
		}
		state := ephemeralState(pod, name)
		switch {
		case state["terminated"] != nil:
			return s.debugFinished(ctx, q, name, header, state["terminated"])
		case state["running"] != nil && !once:
			return tools.Text(header + fmt.Sprintf("It is running `sleep 3600`. Run commands in it with exec: resource=pod/%s, container=%s "+
				"(namespace %s). It can't be removed; it exits when the hour is up.\n", q.Name, name, q.Namespace)), nil, nil
		case state["waiting"] != nil:
			w := state["waiting"]
			if reason, _ := w["reason"].(string); slices.Contains(failedWaiting, reason) {
				return nil, nil, fmt.Errorf("%s%s: %s: %v", header, name, reason, w["message"])
			}
		}
		if !time.Now().Before(deadline) {
			return nil, nil, fmt.Errorf("%sit has not %s after %s; check it with describe pod/%s", header, map[bool]string{true: "finished", false: "started"}[once], wait, q.Name)
		}
		prog.Report(ctx, "waiting for ephemeral container "+name)
		select {
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

// ephemeralState returns the state (waiting, running or terminated, each
// a map) of a pod's ephemeral container.
func ephemeralState(pod *unstructured.Unstructured, name string) map[string]map[string]any {
	out := map[string]map[string]any{}
	if pod == nil {
		return out
	}
	statuses, _, _ := unstructured.NestedSlice(pod.Object, "status", "ephemeralContainerStatuses")
	for _, st := range statuses {
		m, _ := st.(map[string]any)
		if m["name"] != name {
			continue
		}
		state, _ := m["state"].(map[string]any)
		for k, v := range state {
			if vm, ok := v.(map[string]any); ok {
				out[k] = vm
			}
		}
	}
	return out
}

// debugFinished reports a debug container's exit code and output.
func (s *Tools) debugFinished(ctx context.Context, q kube.Query, name, header string, term map[string]any) (*mcp.CallToolResult, any, error) {
	code, _ := term["exitCode"].(int64)
	logs, err := s.read.ContainerLog(ctx, q.Backend, q.Namespace, q.Name, name, debugLogLines)
	var out strings.Builder
	out.WriteString(header)
	fmt.Fprintf(&out, "It exited with code %d", code)
	if reason, _ := term["reason"].(string); reason != "" && reason != "Completed" && reason != "Error" {
		fmt.Fprintf(&out, " (%s)", reason)
	}
	out.WriteString(".\n")
	if err != nil {
		fmt.Fprintf(&out, "Its output is unavailable: %v\n", err)
	} else if logs != "" {
		out.WriteString("Output:\n" + logs)
		if !strings.HasSuffix(logs, "\n") {
			out.WriteString("\n")
		}
	}
	res := tools.TextTail(out.String(), "give command a narrower job")
	res.IsError = code != 0
	return res, nil, nil
}
