package read

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/netpol"
	"github.com/scrothers/kubemcp/internal/registry"
)

// Trace limits.
const (
	traceBudget = 15 * time.Second // for the whole call
	tracePods   = 10               // destination pods checked against policies
	traceRules  = 6                // allow rules listed when no source is given
)

const traceDescription = "Explain why traffic to a Service or pods does or doesn't arrive, hop by hop: Service type and " +
	"selector (with near-miss pods), EndpointSlices and not-ready pods, targetPort resolution, and NetworkPolicies " +
	"(ingress, and with `from` also egress and the DNS pitfall). `to` is svc/NAME, pod/NAME or a workload."

// TraceInput is the trace tool's input.
type TraceInput struct {
	Context       string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	To            string `json:"to" jsonschema:"destination: svc/NAME, pod/NAME, or a workload like deploy/web (its pods)"`
	Port          string `json:"port,omitempty" jsonschema:"destination port, a number or a name (default: every Service port)"`
	From          string `json:"from,omitempty" jsonschema:"source pod or workload, e.g. pod/client; adds policy checks on both sides"`
	Namespace     string `json:"namespace,omitempty" jsonschema:"-n: namespace of to; omit for the context's default namespace"`
	FromNamespace string `json:"fromNamespace,omitempty" jsonschema:"namespace of from (default: namespace)"`
}

// dest is a pod a trace is about, with the port that traffic reaches on it.
type dest struct {
	pod  *unstructured.Unstructured
	port netpol.Port
}

// trace is the state of one trace call.
type trace struct {
	s        *Tools
	b        *kube.Backend
	in       TraceInput
	toNS     string
	toKind   registry.Kind
	to       *unstructured.Unstructured
	src      *unstructured.Unstructured // the from pod, if any
	srcNS    string
	hops     []hop
	notes    []string
	dests    []dest
	policies map[string][]*unstructured.Unstructured // by namespace; nil if unreadable
	nsLabels map[string]nsInfo
}

type nsInfo struct {
	labels map[string]string
	known  bool
}

// Trace is the trace tool: why traffic to a destination does or doesn't
// arrive.
func (s *Tools) Trace(ctx context.Context, _ *mcp.CallToolRequest, in TraceInput) (*mcp.CallToolResult, any, error) {
	ctx, cancel := context.WithTimeout(ctx, traceBudget)
	defer cancel()
	b, targets, err := s.Clusters.ResolveTargets(ctx, in.Context, in.To)
	if err != nil {
		return nil, nil, err
	}
	if len(targets) != 1 || len(targets[0].Names) != 1 {
		return nil, nil, fmt.Errorf("%w: to must be one svc/NAME, pod/NAME or workload/NAME", kube.ErrArgs)
	}
	tr := &trace{s: s, b: b, in: in, toKind: targets[0].Kind, policies: map[string][]*unstructured.Unstructured{}, nsLabels: map[string]nsInfo{}}
	tr.toNS = kube.NamespaceFor(b, tr.toKind, in.Namespace, false)
	if !tr.toKind.Namespaced {
		return nil, nil, fmt.Errorf("%w: %s is cluster-scoped; trace needs a namespaced destination", kube.ErrArgs, kube.KindRef(tr.toKind))
	}
	if tr.to, err = (kube.Query{Backend: b, Kind: tr.toKind, Namespace: tr.toNS, Name: targets[0].Names[0]}).Get(ctx); err != nil {
		return nil, nil, err
	}
	if in.From != "" {
		if err := tr.resolveSource(ctx); err != nil {
			return nil, nil, err
		}
	}
	if err := tr.destination(ctx); err != nil {
		return nil, nil, err
	}
	if len(tr.dests) > 0 {
		tr.ingress(ctx)
		if tr.src != nil {
			tr.egress(ctx)
		}
	}
	return tools.TextWithTrailer(tr.render(), trailer(tr.notes), "trace a narrower destination"), nil, nil
}

func (tr *trace) hop(h hop) { tr.hops = append(tr.hops, h) }

func (tr *trace) note(format string, a ...any) {
	n := fmt.Sprintf(format, a...)
	if !slices.Contains(tr.notes, n) {
		tr.notes = append(tr.notes, n)
	}
}

// resolveSource finds the from pod.
func (tr *trace) resolveSource(ctx context.Context) error {
	podKind, err := kube.ServedPods(tr.b)
	if err != nil {
		return err
	}
	tr.srcNS = cmp.Or(tr.in.FromNamespace, tr.in.Namespace, tr.b.Namespace)
	pod, note, err := tr.s.Clusters.PodFor(ctx, tr.b, podKind, tr.srcNS, tr.in.From)
	if err != nil {
		return fmt.Errorf("from: %w", err)
	}
	if note != "" {
		tr.note("%s", strings.TrimSpace(note)+" as the source")
	}
	tr.src = pod
	return nil
}

// destination traces the destination object down to the pods that traffic
// reaches, filling tr.dests.
func (tr *trace) destination(ctx context.Context) error {
	k := tr.toKind
	switch {
	case k.GVK.Group == "" && k.GVK.Kind == "Service":
		v, err := tr.s.analyzeService(ctx, tr.b, tr.to, tr.in.Port, &tr.notes)
		if err != nil {
			return err
		}
		tr.hops = append(tr.hops, v.hops...)
		if v.stopped {
			return nil
		}
		for _, p := range v.ports {
			for i := range v.pods[:min(len(v.pods), tracePods)] {
				pod := &v.pods[i]
				n, ok := p.perPod[pod.GetName()]
				if !ok {
					continue
				}
				port := netpol.Port{Protocol: p.protocol, Number: n}
				if p.target.StrVal != "" {
					port.Name = p.target.StrVal
				}
				tr.dests = append(tr.dests, dest{pod, port})
			}
		}
		return nil
	case k.GVK.Group == "" && k.GVK.Kind == "Pod":
		return tr.podDestinations(ctx, []unstructured.Unstructured{*tr.to})
	}
	sel, err := kube.WorkloadSelector(tr.to)
	if err != nil {
		return fmt.Errorf("%w: %s/%s: %w", kube.ErrArgs, kube.KindRef(k), tr.to.GetName(), err)
	}
	podKind, err := kube.ServedPods(tr.b)
	if err != nil {
		return err
	}
	pods, err := kube.ListPods(ctx, tr.b, podKind, tr.toNS, sel)
	if err != nil {
		return err
	}
	return tr.podDestinations(ctx, pods)
}

// podDestinations resolves the port on each destination pod. With no port
// given, it uses the pod's first declared container port.
func (tr *trace) podDestinations(_ context.Context, pods []unstructured.Unstructured) error {
	ref := kube.KindRef(tr.toKind) + "/" + tr.to.GetName()
	if len(pods) == 0 {
		tr.hop(hop{markFail, "Destination", ref + " has no pods", nil})
		return nil
	}
	ready := 0
	for i := range pods {
		if podReady(&pods[i]) {
			ready++
		}
	}
	h := hop{markOK, "Destination", fmt.Sprintf("%s: %d %s (%d ready)", ref, len(pods), plural(len(pods), "pod", "pods"), ready), nil}
	if ready < len(pods) {
		h.mark = markWarn
		for i := range pods {
			if !podReady(&pods[i]) && len(h.evidence) < traceMaxNotReady {
				h.evidence = append(h.evidence, fmt.Sprintf("Pod/%s is not ready: %s", pods[i].GetName(), oneLine(notReadyReason(&pods[i]), diagnoseLineRunes)))
			}
		}
	}
	portNum, numErr := strconv.ParseInt(tr.in.Port, 10, 32)
	missing := map[string]bool{}
	for i := range pods {
		if len(tr.dests) >= tracePods {
			break
		}
		pod := &pods[i]
		named, numbers := containerPorts(pod)
		port := netpol.Port{Protocol: "TCP"}
		switch {
		case tr.in.Port == "":
			declared := slices.Sorted(maps.Keys(numbers))
			if len(declared) == 0 {
				return fmt.Errorf("%w: port is required: %s declares no container ports", kube.ErrArgs, ref)
			}
			port.Number = declared[0]
		case numErr == nil:
			port.Number = port32(portNum)
			if !numbers[port.Number] {
				missing[tr.in.Port] = true
			}
		default:
			n, ok := named[tr.in.Port]
			if !ok {
				missing[tr.in.Port] = true
				continue
			}
			port.Number, port.Name = n, tr.in.Port
		}
		tr.dests = append(tr.dests, dest{pod, port})
	}
	for p := range missing {
		if _, err := strconv.Atoi(p); err != nil {
			h.mark = markFail
			h.evidence = append(h.evidence, fmt.Sprintf("no pod declares a container port named %q", oneLine(p, 64)))
		} else if h.mark == markOK {
			h.mark = markWarn
			h.evidence = append(h.evidence, fmt.Sprintf("containerPort %s is not declared by every pod (traffic still works if the app listens there)", p))
		}
	}
	tr.hop(h)
	return nil
}

// render writes the trace.
func (tr *trace) render() string {
	var out strings.Builder
	title := kube.KindRef(tr.toKind) + "/" + tr.to.GetName() + " (namespace " + tr.toNS + ")"
	if tr.in.Port != "" {
		title += " port " + oneLine(tr.in.Port, 64)
	}
	if tr.src != nil {
		title += " from Pod/" + tr.src.GetName() + " (namespace " + tr.srcNS + ")"
	}
	out.WriteString("Trace to " + title + "\n")
	var failed []string
	for _, h := range tr.hops {
		h.render(&out)
		if h.mark == markFail {
			failed = append(failed, h.title)
		}
	}
	if len(failed) == 0 {
		out.WriteString("Result: no blocking hop found in what was checked.\n")
	} else {
		out.WriteString("Result: blocked at " + strings.Join(failed, ", ") + ".\n")
	}
	return out.String()
}
