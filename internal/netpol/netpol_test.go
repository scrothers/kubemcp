package netpol

import (
	"slices"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func pol(t *testing.T, name, ns, spec string) *unstructured.Unstructured {
	t.Helper()
	u := &unstructured.Unstructured{}
	body := `{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"` + name + `","namespace":"` + ns + `"},"spec":` + spec + `}`
	if err := u.UnmarshalJSON([]byte(body)); err != nil {
		t.Fatalf("bad fixture: %v\n%s", err, body)
	}
	return u
}

var (
	web    = Endpoint{Namespace: "shop", Labels: map[string]string{"app": "web"}, IP: "10.0.1.5"}
	client = Endpoint{Namespace: "shop", Labels: map[string]string{"app": "client"}, IP: "10.0.2.7",
		NamespaceLabels: map[string]string{"kubernetes.io/metadata.name": "shop"}, NamespaceKnown: true}
	// A pod in another namespace with known namespace labels.
	prober = Endpoint{Namespace: "ops", Labels: map[string]string{"app": "prober"}, IP: "10.0.3.9",
		NamespaceLabels: map[string]string{"team": "sre", "kubernetes.io/metadata.name": "ops"}, NamespaceKnown: true}
	tcp80 = Port{Protocol: "TCP", Number: 80}
)

func TestEvaluate(t *testing.T) {
	t.Parallel()
	denyAll := `{"podSelector":{}}`
	tests := []struct {
		name        string
		policies    []string // "name|namespace|spec"
		dir         Direction
		subject     Endpoint
		other       Endpoint
		port        Port
		wantAllowed bool
		wantIso     bool
		wantBy      []string
		wantUnknown []string
	}{
		{name: "no policies means open", dir: Ingress, subject: web, other: client, port: tcp80, wantAllowed: true},
		{name: "deny all ingress", policies: []string{"deny|shop|" + denyAll}, dir: Ingress, subject: web, other: client, port: tcp80, wantIso: true},
		{name: "default policyTypes leave egress open", policies: []string{"deny|shop|" + denyAll}, dir: Egress, subject: web, other: client, port: tcp80, wantAllowed: true},
		{
			name:     "egress rules imply Egress isolation",
			policies: []string{`e|shop|{"podSelector":{},"egress":[{"to":[{"podSelector":{"matchLabels":{"app":"db"}}}]}]}`},
			dir:      Egress, subject: web, other: client, port: tcp80, wantIso: true,
		},
		{
			name:     "explicit Egress-only type does not isolate ingress",
			policies: []string{`e|shop|{"podSelector":{},"policyTypes":["Egress"]}`},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantAllowed: true,
		},
		{
			name:     "explicit Egress-only type denies all egress",
			policies: []string{`e|shop|{"podSelector":{},"policyTypes":["Egress"]}`},
			dir:      Egress, subject: web, other: client, port: tcp80, wantIso: true,
		},
		{
			name:     "selector that doesn't select the pod",
			policies: []string{`p|shop|{"podSelector":{"matchLabels":{"app":"db"}}}`},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantAllowed: true,
		},
		{
			name:     "policy in another namespace doesn't apply",
			policies: []string{"p|other|" + denyAll},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantAllowed: true,
		},
		{
			name:     "podSelector peer in the same namespace",
			policies: []string{`allow|shop|{"podSelector":{"matchLabels":{"app":"web"}},"ingress":[{"from":[{"podSelector":{"matchLabels":{"app":"client"}}}]}]}`},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "podSelector peer doesn't reach across namespaces",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"podSelector":{"matchLabels":{"app":"prober"}}}]}]}`},
			dir:      Ingress, subject: web, other: prober, port: tcp80, wantIso: true,
		},
		{
			name:     "peer labels don't match",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"podSelector":{"matchLabels":{"app":"other"}}}]}]}`},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantIso: true,
		},
		{
			name:     "namespaceSelector alone allows every pod there",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"team":"sre"}}}]}]}`},
			dir:      Ingress, subject: web, other: prober, port: tcp80, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "namespaceSelector doesn't match a namespace with other labels",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"team":"sre"}}}]}]}`},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantIso: true,
		},
		{
			name:     "namespaceSelector and podSelector in one peer must both match",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"team":"sre"}},"podSelector":{"matchLabels":{"app":"prober"}}}]}]}`},
			dir:      Ingress, subject: web, other: prober, port: tcp80, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "combined peer with wrong pod labels",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"team":"sre"}},"podSelector":{"matchLabels":{"app":"nope"}}}]}]}`},
			dir:      Ingress, subject: web, other: prober, port: tcp80, wantIso: true,
		},
		{
			name:     "separate peers are ORed",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"team":"sre"}}},{"podSelector":{"matchLabels":{"app":"nope"}}}]}]}`},
			dir:      Ingress, subject: web, other: prober, port: tcp80, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "unknown namespace labels are reported",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"namespaceSelector":{"matchLabels":{"team":"sre"}}}]}]}`},
			dir:      Ingress, subject: web, other: Endpoint{Namespace: "ops", Labels: prober.Labels}, port: tcp80, wantIso: true, wantUnknown: []string{"allow"},
		},
		{
			name:     "ipBlock allows its range",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"ipBlock":{"cidr":"10.0.0.0/16"}}]}]}`},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "ipBlock except carves a hole",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"ipBlock":{"cidr":"10.0.0.0/16","except":["10.0.2.0/24","bogus"]}}]}]}`},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantIso: true,
		},
		{
			name:     "ipBlock outside its range",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"ipBlock":{"cidr":"192.168.0.0/16"}}]}]}`},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantIso: true,
		},
		{
			name:     "ipBlock with no peer IP never matches",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"ipBlock":{"cidr":"0.0.0.0/0"}}]}]}`},
			dir:      Ingress, subject: web, other: Endpoint{Namespace: "shop"}, port: tcp80, wantIso: true,
		},
		{
			name:     "ipv6 block",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"ipBlock":{"cidr":"fd00::/8"}}]}]}`},
			dir:      Ingress, subject: web, other: Endpoint{IP: "fd00::5"}, port: tcp80, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "bad cidr never matches",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"from":[{"ipBlock":{"cidr":"nonsense"}}]}]}`},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantIso: true,
		},
		{
			name:     "empty from allows everyone",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{}]}`},
			dir:      Ingress, subject: web, other: prober, port: tcp80, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "port number match",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"ports":[{"port":8080}]}]}`},
			dir:      Ingress, subject: web, other: client, port: Port{Number: 8080}, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "port number mismatch",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"ports":[{"port":8080}]}]}`},
			dir:      Ingress, subject: web, other: client, port: tcp80, wantIso: true,
		},
		{
			name:     "named port match",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"ports":[{"port":"http"}]}]}`},
			dir:      Ingress, subject: web, other: client, port: Port{Number: 8080, Name: "http"}, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "named port mismatch and unnamed destination",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"ports":[{"port":"http"}]}]}`},
			dir:      Ingress, subject: web, other: client, port: Port{Number: 80}, wantIso: true,
		},
		{
			name:     "endPort range includes its ends",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"ports":[{"port":8000,"endPort":8100}]}]}`},
			dir:      Ingress, subject: web, other: client, port: Port{Number: 8100}, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "endPort range excludes beyond",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"ports":[{"port":8000,"endPort":8100}]}]}`},
			dir:      Ingress, subject: web, other: client, port: Port{Number: 8101}, wantIso: true,
		},
		{
			name:     "protocol defaults to TCP",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"ports":[{"port":53}]}]}`},
			dir:      Ingress, subject: web, other: client, port: Port{Protocol: "UDP", Number: 53}, wantIso: true,
		},
		{
			name:     "UDP rule allows UDP",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"ports":[{"port":53,"protocol":"UDP"}]}]}`},
			dir:      Ingress, subject: web, other: client, port: Port{Protocol: "UDP", Number: 53}, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "protocol-only port entry allows every port of it",
			policies: []string{`allow|shop|{"podSelector":{},"ingress":[{"ports":[{"protocol":"TCP"}]}]}`},
			dir:      Ingress, subject: web, other: client, port: Port{Number: 9999}, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name: "policies are unioned",
			policies: []string{
				"deny|shop|" + denyAll,
				`allow|shop|{"podSelector":{},"ingress":[{"from":[{"podSelector":{"matchLabels":{"app":"client"}}}]}]}`,
			},
			dir: Ingress, subject: web, other: client, port: tcp80, wantAllowed: true, wantIso: true, wantBy: []string{"allow"},
		},
		{
			name:     "egress to DNS pods",
			policies: []string{`dns|shop|{"podSelector":{},"policyTypes":["Egress"],"egress":[{"to":[{"namespaceSelector":{"matchLabels":{"kubernetes.io/metadata.name":"kube-system"}}}],"ports":[{"port":53,"protocol":"UDP"}]}]}`},
			dir:      Egress, subject: web,
			other: Endpoint{Namespace: "kube-system", NamespaceKnown: true, NamespaceLabels: map[string]string{"kubernetes.io/metadata.name": "kube-system"}},
			port:  Port{Protocol: "UDP", Number: 53}, wantAllowed: true, wantIso: true, wantBy: []string{"dns"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var ps []*unstructured.Unstructured
			for _, spec := range tc.policies {
				parts := strings.SplitN(spec, "|", 3)
				ps = append(ps, pol(t, parts[0], parts[1], parts[2]))
			}
			v, err := Evaluate(ps, tc.dir, tc.subject, tc.other, tc.port)
			if err != nil {
				t.Fatal(err)
			}
			if v.Allowed != tc.wantAllowed {
				t.Errorf("Allowed = %v, want %v (%+v)", v.Allowed, tc.wantAllowed, v)
			}
			if v.Isolated() != tc.wantIso {
				t.Errorf("Isolated = %v, want %v", v.Isolated(), tc.wantIso)
			}
			if !slices.Equal(v.AllowedBy, tc.wantBy) {
				t.Errorf("AllowedBy = %v, want %v", v.AllowedBy, tc.wantBy)
			}
			if !slices.Equal(v.Unevaluated, tc.wantUnknown) {
				t.Errorf("Unevaluated = %v, want %v", v.Unevaluated, tc.wantUnknown)
			}
		})
	}
}

func TestEvaluateErrors(t *testing.T) {
	t.Parallel()
	bad := pol(t, "bad", "shop", `{"podSelector":{"matchExpressions":[{"key":"a","operator":"Bogus"}]}}`)
	if _, err := Evaluate([]*unstructured.Unstructured{bad}, Ingress, web, client, tcp80); err == nil {
		t.Error("Evaluate with a bad podSelector: no error")
	}
	badPeer := pol(t, "bad", "shop", `{"podSelector":{},"ingress":[{"from":[{"podSelector":{"matchExpressions":[{"key":"a","operator":"Bogus"}]}}]}]}`)
	if _, err := Evaluate([]*unstructured.Unstructured{badPeer}, Ingress, web, client, tcp80); err == nil {
		t.Error("Evaluate with a bad peer selector: no error")
	}
	badNS := pol(t, "bad", "shop", `{"podSelector":{},"ingress":[{"from":[{"namespaceSelector":{"matchExpressions":[{"key":"a","operator":"Bogus"}]}}]}]}`)
	if _, err := Evaluate([]*unstructured.Unstructured{badNS}, Ingress, web, prober, tcp80); err == nil {
		t.Error("Evaluate with a bad namespaceSelector: no error")
	}
	notAPolicy := pol(t, "x", "shop", `{"podSelector":"nonsense"}`)
	if _, err := Evaluate([]*unstructured.Unstructured{notAPolicy}, Ingress, web, client, tcp80); err == nil {
		t.Error("Evaluate with an undecodable policy: no error")
	}
	if _, err := Summarize([]*unstructured.Unstructured{notAPolicy}, Ingress, web); err == nil {
		t.Error("Summarize with an undecodable policy: no error")
	}
	if _, err := Summarize([]*unstructured.Unstructured{bad}, Ingress, web); err == nil {
		t.Error("Summarize with a bad selector: no error")
	}
	for _, spec := range []string{
		`{"podSelector":{},"ingress":[{"from":[{"podSelector":{"matchExpressions":[{"key":"a","operator":"Bogus"}]}}]}]}`,
		`{"podSelector":{},"ingress":[{"from":[{"namespaceSelector":{"matchExpressions":[{"key":"a","operator":"Bogus"}]}}]}]}`,
	} {
		if _, err := Summarize([]*unstructured.Unstructured{pol(t, "p", "shop", spec)}, Ingress, web); err == nil {
			t.Errorf("Summarize(%s): no error", spec)
		}
	}
}

func TestSummarize(t *testing.T) {
	t.Parallel()
	ps := []*unstructured.Unstructured{
		pol(t, "web-in", "shop", `{"podSelector":{"matchLabels":{"app":"web"}},"ingress":[
			{"from":[{"podSelector":{"matchLabels":{"app":"client"}}},{"namespaceSelector":{"matchLabels":{"team":"sre"}},"podSelector":{}}],"ports":[{"port":80},{"port":8000,"endPort":8100,"protocol":"UDP"}]},
			{"from":[{"ipBlock":{"cidr":"10.0.0.0/8","except":["10.1.0.0/16"]}},{"namespaceSelector":{}}]},
			{"ports":[{"port":"metrics"},{"protocol":"SCTP"}]}]}`),
		pol(t, "other", "shop", `{"podSelector":{"matchLabels":{"app":"db"}},"ingress":[{}]}`),
		pol(t, "deny", "shop", `{"podSelector":{}}`),
	}
	s, err := Summarize(ps, Ingress, web)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"web-in", "deny"}; !slices.Equal(s.Selecting, want) {
		t.Errorf("Selecting = %v, want %v", s.Selecting, want)
	}
	want := []string{
		"web-in: pods app=client in namespace shop or pods (all) in namespaces team=sre; ports TCP/80, UDP/8000-8100",
		"web-in: ip 10.0.0.0/8 except 10.1.0.0/16 or any pod in namespaces (all); any port",
		"web-in: any peer; ports TCP/metrics, SCTP",
	}
	if !slices.Equal(s.Rules, want) {
		t.Errorf("Rules:\n%s\nwant:\n%s", strings.Join(s.Rules, "\n"), strings.Join(want, "\n"))
	}
	if e, err := Summarize(ps, Egress, web); err != nil || len(e.Selecting) != 0 {
		t.Errorf("Summarize(Egress) = %+v, %v; want no selecting policies", e, err)
	}
}
