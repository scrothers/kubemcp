package read

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
)

// Hop marks, as trace prints them.
const (
	markOK   = "✓"
	markFail = "✗"
	markWarn = "⚠"
)

// hop is one step of a trace, and how it went.
type hop struct {
	mark     string
	title    string
	detail   string
	evidence []string
}

// render writes the hop. Cluster text in it was made safe when it was
// built, with oneLine.
func (h hop) render(out *strings.Builder) {
	fmt.Fprintf(out, "%s %s: %s\n", h.mark, h.title, h.detail)
	for _, e := range h.evidence {
		out.WriteString("    - " + e + "\n")
	}
}

// traceMaxNear and friends bound the cluster reads and output of a trace.
const (
	traceMaxNearMisses = 3
	traceNearScan      = 200
	traceMaxNotReady   = 5
)

// svcPort is one of a Service's ports and what it resolves to in the
// selected pods.
type svcPort struct {
	name     string
	port     int32
	protocol string
	target   intstr.IntOrString
	// perPod maps a pod's name to the container port the target resolves
	// to there. A pod that doesn't declare a named target is absent.
	perPod map[string]int32
}

// svcView is what a trace learned about a Service and what backs it.
type svcView struct {
	svc      *unstructured.Unstructured
	selector map[string]string
	pods     []unstructured.Unstructured // the pods the selector matches
	ports    []svcPort                   // the ports the trace is about
	hops     []hop
	stopped  bool // the Service has nothing behind it to trace
}

func (v *svcView) add(h hop) { v.hops = append(v.hops, h) }

// port32 narrows a port number read from JSON; one out of range becomes 0.
func port32(n int64) int32 {
	if n < 0 || n > math.MaxUint16 {
		return 0
	}
	return int32(n)
}

// analyzeService traces a Service to the pods behind it: its type, the
// pods its selector matches, its EndpointSlices, and whether its ports
// resolve. portSel, if set, narrows the ports to one, by number or name.
// The hops record what it found; an error is only for a bad portSel.
func (s *Tools) analyzeService(ctx context.Context, b *kube.Backend, svc *unstructured.Unstructured, portSel string, notes *[]string) (*svcView, error) {
	v := &svcView{svc: svc}
	spec, _ := svc.Object["spec"].(map[string]any)
	typ, _ := spec["type"].(string)
	typ = cmp.Or(typ, "ClusterIP")
	clusterIP, _ := spec["clusterIP"].(string)
	v.selector, _, _ = unstructured.NestedStringMap(svc.Object, "spec", "selector")

	var err error
	if v.ports, err = servicePorts(svc, portSel); err != nil {
		return nil, err
	}
	detail := typ
	if clusterIP == "None" {
		detail += ", headless (DNS returns the pod IPs directly)"
	} else if clusterIP != "" {
		detail += " " + oneLine(clusterIP, 64)
	}
	if typ == "ExternalName" {
		host, _ := spec["externalName"].(string)
		v.add(hop{markOK, "Service " + svc.GetName(), detail + " → " + oneLine(host, 253) + "; a DNS alias with no pods or endpoints, so there is nothing further to trace", nil})
		v.stopped = true
		return v, nil
	}
	v.add(hop{markOK, "Service " + svc.GetName(), detail, nil})

	if len(v.selector) == 0 {
		v.add(hop{markWarn, "Selector", "the Service has no selector, so its endpoints are managed by hand and no pods are selected", nil})
	} else {
		s.selectPods(ctx, b, v, notes)
	}
	s.checkEndpoints(ctx, b, v, notes)
	if len(v.selector) > 0 {
		v.resolvePorts()
	}
	return v, nil
}

// servicePorts reads a Service's ports, keeping only portSel if set.
func servicePorts(svc *unstructured.Unstructured, portSel string) ([]svcPort, error) {
	raw, _, _ := unstructured.NestedSlice(svc.Object, "spec", "ports")
	var all []svcPort
	for _, r := range raw {
		m, ok := r.(map[string]any)
		if !ok {
			continue
		}
		p := svcPort{protocol: "TCP", perPod: map[string]int32{}}
		p.name, _ = m["name"].(string)
		if n, ok := m["port"].(int64); ok {
			p.port = port32(n)
		}
		if proto, _ := m["protocol"].(string); proto != "" {
			p.protocol = proto
		}
		switch t := m["targetPort"].(type) {
		case int64:
			p.target = intstr.FromInt32(port32(t))
		case string:
			p.target = intstr.FromString(t)
		default:
			p.target = intstr.FromInt32(p.port)
		}
		all = append(all, p)
	}
	if portSel == "" {
		return all, nil
	}
	n, numErr := strconv.Atoi(portSel)
	var keep []svcPort
	for _, p := range all {
		if p.name == portSel || (numErr == nil && int(p.port) == n) {
			keep = append(keep, p)
		}
	}
	if len(keep) == 0 {
		names := make([]string, 0, len(all))
		for _, p := range all {
			names = append(names, strings.TrimSpace(p.name+" "+strconv.Itoa(int(p.port))))
		}
		return nil, fmt.Errorf("%w: service %s has no port %q (it has %s)", kube.ErrArgs, svc.GetName(), portSel, strings.Join(names, ", "))
	}
	return keep, nil
}

// selectPods lists the pods the selector matches, and for none, the near
// misses.
func (s *Tools) selectPods(ctx context.Context, b *kube.Backend, v *svcView, notes *[]string) {
	sel := labelsString(v.selector)
	podKind, err := kube.ServedPods(b)
	if err != nil {
		*notes = append(*notes, shortErr(err))
		return
	}
	ns := v.svc.GetNamespace()
	pods, err := kube.ListPods(ctx, b, podKind, ns, sel)
	if err != nil {
		*notes = append(*notes, "pods not listed: "+shortErr(err))
		return
	}
	v.pods = pods
	if len(pods) == 0 {
		h := hop{markFail, "Selector", "no pods match " + oneLine(sel, diagnoseLineRunes) + " in namespace " + ns, nil}
		all, err := kube.Query{Backend: b, Kind: podKind, Namespace: ns, Limit: traceNearScan}.List(ctx)
		if err == nil {
			h.evidence = nearMisses(v.selector, all.Items)
		}
		v.add(h)
		return
	}
	ready := 0
	for i := range pods {
		if podReady(&pods[i]) {
			ready++
		}
	}
	v.add(hop{markOK, "Selector", fmt.Sprintf("%d %s match %s (%d ready)", len(pods), plural(len(pods), "pod", "pods"), oneLine(sel, diagnoseLineRunes), ready), nil})
}

// labelsString renders a label map as a sorted selector, k=v,k=v.
func labelsString(m map[string]string) string {
	parts := make([]string, 0, len(m))
	for k, v := range m {
		parts = append(parts, k+"="+v)
	}
	slices.Sort(parts)
	return strings.Join(parts, ",")
}

// nearMisses lists the pods that share some of the selector's labels, with
// how their labels differ, closest first.
func nearMisses(sel map[string]string, pods []unstructured.Unstructured) []string {
	type miss struct {
		line string
		diff int
	}
	var misses []miss
	for _, p := range pods {
		lbls := p.GetLabels()
		var diffs []string
		matched := 0
		for _, k := range slices.Sorted(maps.Keys(sel)) {
			have, ok := lbls[k]
			switch {
			case ok && have == sel[k]:
				matched++
			case ok:
				diffs = append(diffs, fmt.Sprintf("%s: wants %s, has %s", k, sel[k], have))
			default:
				diffs = append(diffs, k+" is missing")
			}
		}
		if matched == 0 && len(diffs) == len(sel) && !sharesKey(sel, lbls) {
			continue
		}
		misses = append(misses, miss{fmt.Sprintf("near miss Pod/%s: %s", p.GetName(), oneLine(strings.Join(diffs, "; "), diagnoseLineRunes)), len(diffs)})
	}
	slices.SortStableFunc(misses, func(a, b miss) int { return cmp.Or(cmp.Compare(a.diff, b.diff), cmp.Compare(a.line, b.line)) })
	out := make([]string, 0, traceMaxNearMisses)
	for _, m := range misses[:min(len(misses), traceMaxNearMisses)] {
		out = append(out, m.line)
	}
	return out
}

func sharesKey(sel, lbls map[string]string) bool {
	for k := range sel {
		if _, ok := lbls[k]; ok {
			return true
		}
	}
	return false
}

// podReady reports a pod's Ready condition.
func podReady(p *unstructured.Unstructured) bool {
	conds, _, _ := unstructured.NestedSlice(p.Object, "status", "conditions")
	for _, c := range conds {
		if m, ok := c.(map[string]any); ok && m["type"] == "Ready" {
			return m["status"] == "True"
		}
	}
	return false
}

// notReadyReason says briefly why a pod isn't ready.
func notReadyReason(p *unstructured.Unstructured) string {
	if phase, _, _ := unstructured.NestedString(p.Object, "status", "phase"); phase != "" && phase != "Running" {
		if reason, _, _ := unstructured.NestedString(p.Object, "status", "reason"); reason != "" {
			return phase + " (" + reason + ")"
		}
		return phase
	}
	statuses, _, _ := unstructured.NestedSlice(p.Object, "status", "containerStatuses")
	for _, raw := range statuses {
		cs, _ := raw.(map[string]any)
		st, _ := cs["state"].(map[string]any)
		if w, ok := st["waiting"].(map[string]any); ok {
			if r, _ := w["reason"].(string); r != "" {
				return fmt.Sprintf("container %v waiting: %s", cs["name"], r)
			}
		}
		if ready, _ := cs["ready"].(bool); !ready {
			return fmt.Sprintf("container %v is running but not ready (readiness probe failing?)", cs["name"])
		}
	}
	return "its Ready condition is not True"
}

// endpointCounts tallies a Service's EndpointSlices.
type endpointCounts struct {
	slices, ready, notReady, serving, terminating int
}

// checkEndpoints reads the Service's EndpointSlices and compares them with
// the selected pods.
func (s *Tools) checkEndpoints(ctx context.Context, b *kube.Backend, v *svcView, notes *[]string) {
	kind, ok := b.Catalog.Snapshot().Preferred("discovery.k8s.io", "EndpointSlice")
	if !ok {
		*notes = append(*notes, "EndpointSlices are not served by this cluster; endpoints were not checked")
		return
	}
	list, err := kube.Query{Backend: b, Kind: kind, Namespace: v.svc.GetNamespace(), LabelSelector: "kubernetes.io/service-name=" + v.svc.GetName()}.List(ctx)
	if err != nil {
		*notes = append(*notes, "EndpointSlices not read: "+shortErr(err))
		return
	}
	var c endpointCounts
	c.slices = len(list.Items)
	for _, sl := range list.Items {
		eps, _, _ := unstructured.NestedSlice(sl.Object, "endpoints")
		for _, raw := range eps {
			ep, _ := raw.(map[string]any)
			cond, _ := ep["conditions"].(map[string]any)
			ready := cond["ready"] != false // unset means ready
			if ready {
				c.ready++
			} else {
				c.notReady++
			}
			if serving, set := cond["serving"].(bool); (set && serving) || (!set && ready) {
				c.serving++
			}
			if t, _ := cond["terminating"].(bool); t {
				c.terminating++
			}
		}
	}
	detail := fmt.Sprintf("%d ready, %d not ready (%d serving, %d terminating)", c.ready, c.notReady, c.serving, c.terminating)
	switch {
	case c.slices == 0 && len(v.selector) > 0 && len(v.pods) > 0:
		v.add(hop{markFail, "Endpoints", "no EndpointSlices exist for the Service although pods match; the endpoint controller may be behind", nil})
	case c.slices == 0:
		v.add(hop{markFail, "Endpoints", "no EndpointSlices exist for the Service", nil})
	case c.ready == 0:
		v.add(hop{markFail, "Endpoints", "no ready endpoints: " + detail, s.notReadyPods(v)})
	case c.notReady > 0:
		v.add(hop{markWarn, "Endpoints", detail, s.notReadyPods(v)})
	default:
		v.add(hop{markOK, "Endpoints", detail, nil})
	}
}

// notReadyPods lists selected pods that aren't ready, with why.
func (s *Tools) notReadyPods(v *svcView) []string {
	var out []string
	more := 0
	for i := range v.pods {
		p := &v.pods[i]
		if podReady(p) {
			continue
		}
		if len(out) >= traceMaxNotReady {
			more++
			continue
		}
		out = append(out, fmt.Sprintf("Pod/%s is not ready: %s", p.GetName(), oneLine(notReadyReason(p), diagnoseLineRunes)))
	}
	if more > 0 {
		out = append(out, fmt.Sprintf("… %d more not ready", more))
	}
	return out
}

// containerPorts lists a pod's declared container ports.
func containerPorts(p *unstructured.Unstructured) (named map[string]int32, numbers map[int32]bool) {
	named, numbers = map[string]int32{}, map[int32]bool{}
	cs, _, _ := unstructured.NestedSlice(p.Object, "spec", "containers")
	for _, raw := range cs {
		c, _ := raw.(map[string]any)
		ports, _ := c["ports"].([]any)
		for _, rp := range ports {
			m, _ := rp.(map[string]any)
			n, ok := m["containerPort"].(int64)
			if !ok {
				continue
			}
			numbers[port32(n)] = true
			if name, _ := m["name"].(string); name != "" {
				named[name] = port32(n)
			}
		}
	}
	return named, numbers
}

// resolvePorts resolves each Service port's targetPort against the
// selected pods.
func (v *svcView) resolvePorts() {
	if len(v.pods) == 0 || len(v.ports) == 0 {
		return
	}
	var h hop
	h.mark, h.title = markOK, "Ports"
	var parts []string
	for i := range v.ports {
		p := &v.ports[i]
		declared := 0
		for j := range v.pods {
			named, numbers := containerPorts(&v.pods[j])
			switch p.target.Type {
			case intstr.String:
				if n, ok := named[p.target.StrVal]; ok {
					p.perPod[v.pods[j].GetName()] = n
					declared++
				}
			default:
				p.perPod[v.pods[j].GetName()] = p.target.IntVal
				if numbers[p.target.IntVal] {
					declared++
				}
			}
		}
		label := fmt.Sprintf("%s/%d → %s", p.protocol, p.port, p.target.String())
		switch {
		case p.target.Type == intstr.String && declared == 0:
			h.mark = markFail
			h.evidence = append(h.evidence, fmt.Sprintf("%s: no selected pod declares a container port named %q, so the Service has no target port", label, oneLine(p.target.StrVal, 64)))
		case p.target.Type == intstr.Int && declared == 0:
			if h.mark == markOK {
				h.mark = markWarn
			}
			h.evidence = append(h.evidence, fmt.Sprintf("%s: no selected pod declares containerPort %d (traffic still works if the app listens there)", label, p.target.IntVal))
		default:
			parts = append(parts, label)
		}
	}
	h.detail = strings.Join(parts, ", ")
	if h.detail == "" {
		h.detail = "target ports do not resolve"
	}
	v.add(h)
}
