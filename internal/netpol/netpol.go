package netpol

import (
	"encoding/json"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// Direction is which way a policy restricts traffic, from the point of view
// of the pod the policy selects.
type Direction string

// The two directions a NetworkPolicy can restrict.
const (
	Ingress Direction = "Ingress"
	Egress  Direction = "Egress"
)

// Endpoint is one side of a connection.
type Endpoint struct {
	Namespace string
	// Labels are the pod's labels.
	Labels map[string]string
	// IP is the pod's IP, matched against ipBlock rules.
	IP string
	// NamespaceLabels are the labels of Namespace. They count only if
	// NamespaceKnown is set; otherwise rules with a namespaceSelector can't
	// be evaluated for this endpoint.
	NamespaceLabels map[string]string
	NamespaceKnown  bool
}

// Port is the destination port of a connection.
type Port struct {
	// Protocol is TCP, UDP or SCTP; empty means TCP.
	Protocol string
	Number   int32
	// Name is the container port's name, if it has one.
	Name string
}

// Verdict is whether the policies selecting a pod allow a connection.
type Verdict struct {
	Direction Direction
	// Selecting names the policies that select the pod and restrict this
	// direction. If there are none, the pod is not isolated and all traffic
	// is allowed.
	Selecting []string
	// Allowed reports that the connection is permitted.
	Allowed bool
	// AllowedBy names the policies with a rule that permits it.
	AllowedBy []string
	// Unevaluated names policies with namespaceSelector rules that couldn't
	// be evaluated, since the peer's namespace labels are unknown. Those
	// rules count as not matching, so a denial may be wrong if any are set.
	Unevaluated []string
}

// Isolated reports whether any policy restricts the pod in this direction.
func (v Verdict) Isolated() bool { return len(v.Selecting) > 0 }

// policy is the part of a NetworkPolicy the evaluation reads.
type policy struct {
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
	Spec struct {
		PodSelector metav1.LabelSelector `json:"podSelector"`
		PolicyTypes []Direction          `json:"policyTypes"`
		Ingress     []struct {
			From  []peer `json:"from"`
			Ports []port `json:"ports"`
		} `json:"ingress"`
		Egress []struct {
			To    []peer `json:"to"`
			Ports []port `json:"ports"`
		} `json:"egress"`
	} `json:"spec"`
}

type peer struct {
	PodSelector       *metav1.LabelSelector `json:"podSelector"`
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector"`
	IPBlock           *struct {
		CIDR   string   `json:"cidr"`
		Except []string `json:"except"`
	} `json:"ipBlock"`
}

type port struct {
	Protocol *string             `json:"protocol"`
	Port     *intstr.IntOrString `json:"port"`
	EndPort  *int32              `json:"endPort"`
}

// rule is one ingress or egress rule, whichever direction it is in.
type rule struct {
	peers []peer
	ports []port
}

func parse(u *unstructured.Unstructured) (*policy, error) {
	raw, err := json.Marshal(u.Object)
	if err != nil {
		return nil, fmt.Errorf("netpol: encode %s: %w", u.GetName(), err)
	}
	var p policy
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("netpol: decode %s: %w", u.GetName(), err)
	}
	return &p, nil
}

// types returns the directions the policy restricts. A policy that lists
// none restricts ingress, and egress too if it has egress rules.
func (p *policy) types() []Direction {
	if len(p.Spec.PolicyTypes) > 0 {
		return p.Spec.PolicyTypes
	}
	if len(p.Spec.Egress) > 0 {
		return []Direction{Ingress, Egress}
	}
	return []Direction{Ingress}
}

func (p *policy) rules(dir Direction) []rule {
	var out []rule
	if dir == Ingress {
		for _, r := range p.Spec.Ingress {
			out = append(out, rule{peers: r.From, ports: r.Ports})
		}
		return out
	}
	for _, r := range p.Spec.Egress {
		out = append(out, rule{peers: r.To, ports: r.Ports})
	}
	return out
}

// selects reports whether the policy applies to the pod in dir.
func (p *policy) selects(dir Direction, pod Endpoint) (bool, error) {
	if p.Metadata.Namespace != pod.Namespace || !slices.Contains(p.types(), dir) {
		return false, nil
	}
	return matches(&p.Spec.PodSelector, pod.Labels)
}

// matches reports whether a label selector selects a label set. A nil
// selector selects nothing here; callers handle absence themselves.
func matches(sel *metav1.LabelSelector, set map[string]string) (bool, error) {
	s, err := metav1.LabelSelectorAsSelector(sel)
	if err != nil {
		return false, fmt.Errorf("netpol: bad label selector: %w", err)
	}
	return s.Matches(labels.Set(set)), nil
}

// Evaluate decides whether the policies allow a connection to or from
// subject, the pod the policies would select. For Ingress, other is the
// connecting pod and port is the port on subject. For Egress, other is the
// pod subject connects to and port is the port on other.
func Evaluate(policies []*unstructured.Unstructured, dir Direction, subject, other Endpoint, port Port) (Verdict, error) {
	v := Verdict{Direction: dir}
	for _, u := range policies {
		p, err := parse(u)
		if err != nil {
			return v, err
		}
		ok, err := p.selects(dir, subject)
		if err != nil {
			return v, err
		}
		if !ok {
			continue
		}
		v.Selecting = append(v.Selecting, p.Metadata.Name)
		allowed, unknown, err := p.allows(dir, other, port)
		if err != nil {
			return v, err
		}
		if allowed {
			v.AllowedBy = append(v.AllowedBy, p.Metadata.Name)
		}
		if unknown {
			v.Unevaluated = append(v.Unevaluated, p.Metadata.Name)
		}
	}
	v.Allowed = !v.Isolated() || len(v.AllowedBy) > 0
	return v, nil
}

// allows reports whether any rule of the policy permits the connection, and
// whether some rule couldn't be evaluated.
func (p *policy) allows(dir Direction, other Endpoint, dst Port) (allowed, unknown bool, err error) {
	for _, r := range p.rules(dir) {
		if !portMatches(r.ports, dst) {
			continue
		}
		if len(r.peers) == 0 {
			return true, unknown, nil
		}
		for _, pe := range r.peers {
			ok, unk, err := p.peerMatches(pe, other)
			if err != nil {
				return false, false, err
			}
			unknown = unknown || unk
			if ok {
				return true, unknown, nil
			}
		}
	}
	return false, unknown, nil
}

// peerMatches reports whether a rule's peer covers the endpoint. unknown is
// set when it would need namespace labels that aren't known.
func (p *policy) peerMatches(pe peer, other Endpoint) (match, unknown bool, err error) {
	if pe.IPBlock != nil {
		return ipBlockMatches(pe.IPBlock.CIDR, pe.IPBlock.Except, other.IP), false, nil
	}
	if pe.NamespaceSelector != nil {
		if !other.NamespaceKnown {
			return false, true, nil
		}
		ok, err := matches(pe.NamespaceSelector, other.NamespaceLabels)
		if err != nil || !ok {
			return false, false, err
		}
	} else if other.Namespace != p.Metadata.Namespace {
		return false, false, nil // a podSelector alone means the policy's own namespace
	}
	if pe.PodSelector == nil {
		return true, false, nil
	}
	ok, err := matches(pe.PodSelector, other.Labels)
	return ok, false, err
}

func ipBlockMatches(cidr string, except []string, ip string) bool {
	addr, err := netip.ParseAddr(ip)
	if err != nil {
		return false
	}
	addr = addr.Unmap()
	prefix, err := netip.ParsePrefix(cidr)
	if err != nil || !prefix.Contains(addr) {
		return false
	}
	for _, e := range except {
		if ex, err := netip.ParsePrefix(e); err == nil && ex.Contains(addr) {
			return false
		}
	}
	return true
}

// portMatches reports whether a rule's port list covers the destination
// port. An empty list covers every port.
func portMatches(ports []port, dst Port) bool {
	if len(ports) == 0 {
		return true
	}
	return slices.ContainsFunc(ports, func(rp port) bool { return rp.matches(dst) })
}

func (rp port) matches(dst Port) bool {
	proto := "TCP"
	if rp.Protocol != nil {
		proto = *rp.Protocol
	}
	if proto != protocolOf(dst) {
		return false
	}
	switch {
	case rp.Port == nil:
		return true
	case rp.Port.Type == intstr.String:
		return dst.Name != "" && rp.Port.StrVal == dst.Name
	case rp.EndPort != nil:
		return dst.Number >= rp.Port.IntVal && dst.Number <= *rp.EndPort
	}
	return dst.Number == rp.Port.IntVal
}

func protocolOf(p Port) string {
	if p.Protocol == "" {
		return "TCP"
	}
	return p.Protocol
}

// Summary describes what the policies selecting a pod allow in one
// direction, for a caller that has no particular peer in mind.
type Summary struct {
	Direction Direction
	// Selecting names the policies that restrict the pod; none means all
	// traffic is allowed.
	Selecting []string
	// Rules describes each allow rule in words, by policy. Empty when the
	// pod is isolated means nothing is allowed.
	Rules []string
}

// Summarize lists what the policies selecting subject allow in dir.
func Summarize(policies []*unstructured.Unstructured, dir Direction, subject Endpoint) (Summary, error) {
	s := Summary{Direction: dir}
	for _, u := range policies {
		p, err := parse(u)
		if err != nil {
			return s, err
		}
		ok, err := p.selects(dir, subject)
		if err != nil {
			return s, err
		}
		if !ok {
			continue
		}
		s.Selecting = append(s.Selecting, p.Metadata.Name)
		for _, r := range p.rules(dir) {
			text, err := r.describe(p.Metadata.Namespace)
			if err != nil {
				return s, err
			}
			s.Rules = append(s.Rules, p.Metadata.Name+": "+text)
		}
	}
	return s, nil
}

// describe renders a rule as "pods app=web; ports TCP/80".
func (r rule) describe(ns string) (string, error) {
	who := "any peer"
	if len(r.peers) > 0 {
		parts := make([]string, 0, len(r.peers))
		for _, pe := range r.peers {
			s, err := pe.describe(ns)
			if err != nil {
				return "", err
			}
			parts = append(parts, s)
		}
		who = strings.Join(parts, " or ")
	}
	where := "any port"
	if len(r.ports) > 0 {
		ps := make([]string, 0, len(r.ports))
		for _, rp := range r.ports {
			ps = append(ps, rp.String())
		}
		where = "ports " + strings.Join(ps, ", ")
	}
	return who + "; " + where, nil
}

func (pe peer) describe(ns string) (string, error) {
	if pe.IPBlock != nil {
		s := "ip " + pe.IPBlock.CIDR
		if len(pe.IPBlock.Except) > 0 {
			s += " except " + strings.Join(pe.IPBlock.Except, ", ")
		}
		return s, nil
	}
	pods, nss := "any pod", "namespace "+ns
	if pe.PodSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(pe.PodSelector)
		if err != nil {
			return "", fmt.Errorf("netpol: bad label selector: %w", err)
		}
		pods = "pods " + selectorText(sel)
	}
	if pe.NamespaceSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(pe.NamespaceSelector)
		if err != nil {
			return "", fmt.Errorf("netpol: bad label selector: %w", err)
		}
		nss = "namespaces " + selectorText(sel)
	}
	return pods + " in " + nss, nil
}

func selectorText(sel labels.Selector) string {
	if sel.Empty() {
		return "(all)"
	}
	return sel.String()
}

func (rp port) String() string {
	proto := "TCP"
	if rp.Protocol != nil {
		proto = *rp.Protocol
	}
	switch {
	case rp.Port == nil:
		return proto
	case rp.EndPort != nil:
		return fmt.Sprintf("%s/%d-%d", proto, rp.Port.IntVal, *rp.EndPort)
	}
	return proto + "/" + rp.Port.String()
}
