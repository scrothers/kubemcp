package read

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/netpol"
)

// cniNote is added whenever a policy applies to the traffic traced.
const cniNote = "NetworkPolicies take effect only if the cluster's network plugin (CNI) enforces them."

// policiesIn lists a namespace's NetworkPolicies, once. It reports false,
// with a note, when they can't be read.
func (tr *trace) policiesIn(ctx context.Context, ns string) ([]*unstructured.Unstructured, bool) {
	if p, ok := tr.policies[ns]; ok {
		return p, p != nil
	}
	tr.policies[ns] = nil
	kind, ok := tr.b.Catalog.Snapshot().Preferred("networking.k8s.io", "NetworkPolicy")
	if !ok {
		tr.note("NetworkPolicy is not served by this cluster; policies were not evaluated")
		return nil, false
	}
	list, err := kube.Query{Backend: tr.b, Kind: kind, Namespace: ns}.List(ctx)
	if err != nil {
		tr.note("NetworkPolicies in namespace %s not read: %s; policies were not evaluated", ns, shortErr(err))
		return nil, false
	}
	pols := make([]*unstructured.Unstructured, 0, len(list.Items))
	for i := range list.Items {
		pols = append(pols, &list.Items[i])
	}
	tr.policies[ns] = pols
	return pols, true
}

// namespaceInfo reads a namespace's labels, once. If it can't be read, the
// labels are unknown and namespaceSelector rules can't be evaluated.
func (tr *trace) namespaceInfo(ctx context.Context, name string) nsInfo {
	if info, ok := tr.nsLabels[name]; ok {
		return info
	}
	var info nsInfo
	kind, ok := tr.b.Catalog.Snapshot().Preferred("", "Namespace")
	if ok {
		ns, err := kube.Query{Backend: tr.b, Kind: kind, Name: name}.Get(ctx)
		if err == nil {
			info = nsInfo{labels: ns.GetLabels(), known: true}
		} else {
			tr.note("namespace %s not read: %s; namespaceSelector rules were not evaluated", name, shortErr(err))
		}
	} else {
		tr.note("namespaces are not served; namespaceSelector rules were not evaluated")
	}
	tr.nsLabels[name] = info
	return info
}

// endpoint describes a pod for policy evaluation. Namespace labels are
// read only when withNS is set, since only a peer needs them.
func (tr *trace) endpoint(ctx context.Context, pod *unstructured.Unstructured, ns string, withNS bool) netpol.Endpoint {
	ip, _, _ := unstructured.NestedString(pod.Object, "status", "podIP")
	e := netpol.Endpoint{Namespace: ns, Labels: pod.GetLabels(), IP: ip}
	if withNS {
		info := tr.namespaceInfo(ctx, ns)
		e.NamespaceLabels, e.NamespaceKnown = info.labels, info.known
	}
	return e
}

// verdictGroup is the destination pods and ports that got one verdict.
type verdictGroup struct {
	v     netpol.Verdict
	pods  []string
	ports []string
}

// groupVerdicts evaluates every destination and merges equal verdicts.
func (tr *trace) groupVerdicts(eval func(d dest) (netpol.Verdict, error)) ([]*verdictGroup, error) {
	var groups []*verdictGroup
	byKey := map[string]*verdictGroup{}
	for _, d := range tr.dests {
		v, err := eval(d)
		if err != nil {
			return nil, err
		}
		key := fmt.Sprint(v.Allowed, v.Selecting, v.AllowedBy, v.Unevaluated)
		g := byKey[key]
		if g == nil {
			g = &verdictGroup{v: v}
			byKey[key] = g
			groups = append(groups, g)
		}
		if name := d.pod.GetName(); !slices.Contains(g.pods, name) {
			g.pods = append(g.pods, name)
		}
		if p := portLabel(d.port); !slices.Contains(g.ports, p) {
			g.ports = append(g.ports, p)
		}
	}
	return groups, nil
}

func portLabel(p netpol.Port) string {
	proto := p.Protocol
	if proto == "" {
		proto = "TCP"
	}
	return fmt.Sprintf("%s/%d", proto, p.Number)
}

// podNames names up to two pods and counts the rest.
func podNames(names []string) string {
	shown := names[:min(len(names), 2)]
	parts := make([]string, 0, len(shown))
	for _, n := range shown {
		parts = append(parts, "Pod/"+n)
	}
	s := strings.Join(parts, ", ")
	if more := len(names) - len(shown); more > 0 {
		s += fmt.Sprintf(" (+%d more)", more)
	}
	return s
}

// verdictHop turns a group's verdict into a hop. peer says who the other
// side is, for the blocked message.
func verdictHop(title string, g *verdictGroup, peer string) hop {
	where := podNames(g.pods) + " on " + strings.Join(g.ports, ", ")
	selected, allowed := "the pod", peer
	if g.v.Direction == netpol.Egress {
		// Egress policies select the source, so it is the subject and the
		// destination pods are what a rule must allow.
		where = peer + " to " + where
		selected, allowed = peer, "this destination"
	}
	dir := strings.ToLower(string(g.v.Direction))
	switch {
	case !g.v.Isolated():
		return hop{markOK, title, fmt.Sprintf("%s: no %s policy selects %s, so all %s is allowed", where, dir, selected, dir), nil}
	case g.v.Allowed:
		return hop{markOK, title, fmt.Sprintf("%s: allowed by %s", where, strings.Join(g.v.AllowedBy, ", ")), nil}
	}
	h := hop{markFail, title, fmt.Sprintf("%s: blocked. %s policy %s selects %s, and no rule allows %s", where, string(g.v.Direction), strings.Join(g.v.Selecting, ", "), selected, allowed), nil}
	if len(g.v.Unevaluated) > 0 {
		h.mark = markWarn
		h.detail = strings.Replace(h.detail, "blocked.", "possibly blocked.", 1)
		h.evidence = append(h.evidence, "policy "+strings.Join(g.v.Unevaluated, ", ")+" has namespaceSelector rules that could not be evaluated")
	}
	return h
}

// ingress checks the NetworkPolicies that select the destination pods.
func (tr *trace) ingress(ctx context.Context) {
	pols, ok := tr.policiesIn(ctx, tr.toNS)
	if !ok {
		return
	}
	if tr.src == nil {
		tr.ingressSummary(ctx, pols)
		return
	}
	src := tr.endpoint(ctx, tr.src, tr.srcNS, true)
	groups, err := tr.groupVerdicts(func(d dest) (netpol.Verdict, error) {
		return netpol.Evaluate(pols, netpol.Ingress, tr.endpoint(ctx, d.pod, tr.toNS, false), src, d.port)
	})
	if err != nil {
		tr.note("ingress policies not evaluated: %s", shortErr(err))
		return
	}
	peer := fmt.Sprintf("Pod/%s (namespace %s, labels %s)", tr.src.GetName(), tr.srcNS, oneLine(labelsString(tr.src.GetLabels()), diagnoseLineRunes))
	for _, g := range groups {
		if g.v.Isolated() {
			tr.note("%s", cniNote)
		}
		tr.hop(verdictHop("Ingress policy", g, peer))
	}
}

// ingressSummary says what the ingress policies on the destination allow,
// when no source was given.
func (tr *trace) ingressSummary(ctx context.Context, pols []*unstructured.Unstructured) {
	type shown struct {
		s    netpol.Summary
		pods []string
	}
	bySet := map[string]*shown{}
	var order []*shown
	for _, d := range tr.dests {
		s, err := netpol.Summarize(pols, netpol.Ingress, tr.endpoint(ctx, d.pod, tr.toNS, false))
		if err != nil {
			tr.note("ingress policies not evaluated: %s", shortErr(err))
			return
		}
		key := strings.Join(s.Selecting, ",")
		sh := bySet[key]
		if sh == nil {
			sh = &shown{s: s}
			bySet[key] = sh
			order = append(order, sh)
		}
		if !slices.Contains(sh.pods, d.pod.GetName()) {
			sh.pods = append(sh.pods, d.pod.GetName())
		}
	}
	for _, sh := range order {
		pods := podNames(sh.pods)
		switch {
		case len(sh.s.Selecting) == 0:
			tr.hop(hop{markOK, "Ingress policy", pods + ": no ingress policy selects the pod, so all ingress is allowed", nil})
		case len(sh.s.Rules) == 0:
			tr.note("%s", cniNote)
			tr.hop(hop{markFail, "Ingress policy", fmt.Sprintf("%s: policy %s selects the pod and allows nothing, so all ingress is denied", pods, strings.Join(sh.s.Selecting, ", ")), nil})
		default:
			tr.note("%s", cniNote)
			h := hop{markWarn, "Ingress policy", fmt.Sprintf("%s: ingress is restricted by %s; it allows", pods, strings.Join(sh.s.Selecting, ", ")), nil}
			for _, r := range sh.s.Rules[:min(len(sh.s.Rules), traceRules)] {
				h.evidence = append(h.evidence, oneLine(r, diagnoseLineRunes))
			}
			if more := len(sh.s.Rules) - traceRules; more > 0 {
				h.evidence = append(h.evidence, fmt.Sprintf("… %d more rules", more))
			}
			tr.hop(h)
		}
	}
}

// kubeDNSLabels select CoreDNS and kube-dns pods.
var kubeDNSLabels = map[string]string{"k8s-app": "kube-dns"}

// egress checks the NetworkPolicies that select the source pod: whether
// they let it reach the destination, and DNS.
func (tr *trace) egress(ctx context.Context) {
	pols, ok := tr.policiesIn(ctx, tr.srcNS)
	if !ok {
		return
	}
	src := tr.endpoint(ctx, tr.src, tr.srcNS, false)
	groups, err := tr.groupVerdicts(func(d dest) (netpol.Verdict, error) {
		return netpol.Evaluate(pols, netpol.Egress, src, tr.endpoint(ctx, d.pod, tr.toNS, true), d.port)
	})
	if err != nil {
		tr.note("egress policies not evaluated: %s", shortErr(err))
		return
	}
	isolated := false
	for _, g := range groups {
		isolated = isolated || g.v.Isolated()
		tr.hop(verdictHop("Egress policy", g, "Pod/"+tr.src.GetName()))
	}
	if !isolated {
		return
	}
	tr.note("%s", cniNote)
	tr.dnsEgress(ctx, pols, src)
}

// dnsEgress checks the classic pitfall: an egress policy that allows the
// destination but not DNS, so names don't resolve.
func (tr *trace) dnsEgress(ctx context.Context, pols []*unstructured.Unstructured, src netpol.Endpoint) {
	dns := netpol.Endpoint{Namespace: "kube-system", Labels: kubeDNSLabels}
	if podKind, err := kube.ServedPods(tr.b); err == nil {
		if pods, err := kube.ListPods(ctx, tr.b, podKind, "kube-system", labelsString(kubeDNSLabels)); err == nil && len(pods) > 0 {
			dns = tr.endpoint(ctx, &pods[0], "kube-system", false)
		}
	}
	info := tr.namespaceInfo(ctx, "kube-system")
	dns.NamespaceLabels, dns.NamespaceKnown = info.labels, info.known
	v, err := netpol.Evaluate(pols, netpol.Egress, src, dns, netpol.Port{Protocol: "UDP", Number: 53})
	if err != nil {
		tr.note("DNS egress not evaluated: %s", shortErr(err))
		return
	}
	if v.Allowed {
		tr.hop(hop{markOK, "Egress DNS", "UDP/53 to kube-dns is allowed, so names resolve", nil})
		return
	}
	h := hop{markWarn, "Egress DNS", fmt.Sprintf("egress policy %s selects the source pod and allows no UDP/53 to kube-dns, so lookups of Service names fail even if the destination is allowed; allow UDP and TCP 53 to the kube-dns pods in kube-system", strings.Join(v.Selecting, ", ")), nil}
	if tr.toKind.GVK.Group == "" && tr.toKind.GVK.Kind == "Service" {
		h.mark = markFail
	}
	if len(v.Unevaluated) > 0 {
		h.evidence = append(h.evidence, "policy "+strings.Join(v.Unevaluated, ", ")+" has namespaceSelector rules that could not be evaluated")
	}
	tr.hop(h)
}
