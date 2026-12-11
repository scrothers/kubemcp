package read

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/output"
	"github.com/scrothers/kubemcp/internal/registry"
)

const canIDescription = "Like `kubectl auth can-i`: ask the API server whether your kubeconfig user may " +
	"do something, before trying it. verb takes one verb or several (`create,delete`); resource takes " +
	"kubectl's forms (`pods`, `deploy/web`, `deployments.apps`, `*`). Use subresource for `pods/log` style " +
	"access, nonResourceURL for paths such as /healthz, and list to show every rule you have in a namespace. " +
	"It also says when kubemcp itself won't write to the context."

const whoAmIDescription = "Like `kubectl auth whoami`: show the user, groups and extra attributes the API " +
	"server authenticates your kubeconfig credentials as, and whether kubemcp allows writes to the context."

type canIInput struct {
	Context        string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Verb           string `json:"verb,omitempty" jsonschema:"verb or comma-separated verbs: get, list, watch, create, update, patch, delete, deletecollection, or *"`
	Resource       string `json:"resource,omitempty" jsonschema:"TYPE, TYPE/NAME or TYPE NAME, as in kubectl; * for every resource"`
	Subresource    string `json:"subresource,omitempty" jsonschema:"--subresource, e.g. log, exec, scale, status"`
	Namespace      string `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	AllNamespaces  bool   `json:"allNamespaces,omitempty" jsonschema:"-A: ask about every namespace"`
	NonResourceURL string `json:"nonResourceURL,omitempty" jsonschema:"a non-resource path such as /healthz or /logs/*, instead of resource"`
	List           bool   `json:"list,omitempty" jsonschema:"--list: show every rule you have in the namespace"`
}

type whoAmIInput struct {
	Context string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
}

var (
	accessReviews = schema.GroupVersionResource{Group: "authorization.k8s.io", Version: "v1", Resource: "selfsubjectaccessreviews"}
	rulesReviews  = schema.GroupVersionResource{Group: "authorization.k8s.io", Version: "v1", Resource: "selfsubjectrulesreviews"}
)

// mutatingVerbs are the verbs kubemcp's write gate stands between.
var mutatingVerbs = []string{"create", "update", "patch", "delete", "deletecollection", "escalate", "bind", "impersonate", "approve", "sign", "*"}

// accessAsk is one question for a SelfSubjectAccessReview.
type accessAsk struct {
	attrs map[string]any // resourceAttributes or nonResourceAttributes, without the verb
	field string         // which of the two
	what  string         // how the question reads in output, after the verb
}

// Access is the API server's answer to a SelfSubjectAccessReview.
type Access struct {
	Allowed         bool
	Denied          bool // an authorizer explicitly denied the request
	Reason          string
	EvaluationError string
}

// AccessReview asks the API server whether the kubeconfig user may do what
// attrs describe: the resourceAttributes of a SelfSubjectAccessReview, such
// as verb, group, resource, namespace and name.
func (s *Tools) AccessReview(ctx context.Context, b *kube.Backend, attrs map[string]any) (Access, error) {
	return s.review(ctx, b, "resourceAttributes", attrs)
}

func (s *Tools) review(ctx context.Context, b *kube.Backend, field string, attrs map[string]any) (Access, error) {
	review := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "authorization.k8s.io/v1",
		"kind":       "SelfSubjectAccessReview",
		"spec":       map[string]any{field: attrs},
	}}
	got, err := b.Dynamic.Resource(accessReviews).Create(ctx, review, metav1.CreateOptions{})
	if err != nil {
		return Access{}, fmt.Errorf("selfsubjectaccessreviews: %w", b.Explain(err))
	}
	var a Access
	a.Allowed, _, _ = unstructured.NestedBool(got.Object, "status", "allowed")
	a.Denied, _, _ = unstructured.NestedBool(got.Object, "status", "denied")
	a.Reason, _, _ = unstructured.NestedString(got.Object, "status", "reason")
	a.EvaluationError, _, _ = unstructured.NestedString(got.Object, "status", "evaluationError")
	return a, nil
}

func (s *Tools) canI(ctx context.Context, _ *mcp.CallToolRequest, in canIInput) (*mcp.CallToolResult, any, error) {
	if in.List {
		return s.listRules(ctx, in)
	}
	verbs := splitList(in.Verb)
	if len(verbs) == 0 {
		return nil, nil, fmt.Errorf("%w: verb is required (or list: true)", kube.ErrArgs)
	}
	b, ask, err := s.accessQuestion(ctx, in)
	if err != nil {
		return nil, nil, err
	}

	var out strings.Builder
	writable := s.Clusters.Writable(b.Name)
	gated := false
	for _, verb := range verbs {
		attrs := map[string]any{"verb": verb}
		for k, v := range ask.attrs {
			attrs[k] = v
		}
		got, err := s.review(ctx, b, ask.field, attrs)
		if err != nil {
			return nil, nil, err
		}
		allowed := got.Allowed
		answer := "no"
		if allowed {
			answer = "yes"
		}
		fmt.Fprintf(&out, "%s %s: %s", verb, ask.what, answer)
		var notes []string
		if got.Denied {
			notes = append(notes, "explicitly denied")
		}
		if got.Reason != "" {
			notes = append(notes, got.Reason)
		}
		if got.EvaluationError != "" {
			notes = append(notes, "evaluation error: "+got.EvaluationError)
		}
		if allowed && !writable && ask.field == "resourceAttributes" && slices.Contains(mutatingVerbs, verb) {
			notes = append(notes, "RBAC allows this, but kubemcp is read-only for this context")
			gated = true
		}
		if len(notes) > 0 {
			fmt.Fprintf(&out, " (%s)", strings.Join(notes, "; "))
		}
		out.WriteString("\n")
	}
	if gated {
		out.WriteString("\n" + s.writeGateNote(b.Name) + "\n")
	}
	return tools.Text(out.String()), nil, nil
}

// accessQuestion resolves what canI asks about: a resource, resolved
// against discovery, or a non-resource URL.
func (s *Tools) accessQuestion(ctx context.Context, in canIInput) (*kube.Backend, accessAsk, error) {
	if in.NonResourceURL != "" {
		if in.Resource != "" || in.Subresource != "" {
			return nil, accessAsk{}, fmt.Errorf("%w: nonResourceURL replaces resource and subresource", kube.ErrArgs)
		}
		b, err := s.Clusters.Lookup(in.Context)
		if err != nil {
			return nil, accessAsk{}, err
		}
		return b, accessAsk{field: "nonResourceAttributes", attrs: map[string]any{"path": in.NonResourceURL}, what: in.NonResourceURL}, nil
	}
	if in.Resource == "" {
		return nil, accessAsk{}, fmt.Errorf("%w: resource or nonResourceURL is required", kube.ErrArgs)
	}
	refs, err := kube.ParseResources(in.Resource)
	if err != nil {
		return nil, accessAsk{}, err
	}
	if len(refs) != 1 || len(refs[0].Names) > 1 {
		return nil, accessAsk{}, fmt.Errorf("%w: ask about one resource type and at most one name", kube.ErrArgs)
	}
	ref := refs[0]
	attrs := map[string]any{}
	var (
		b    *kube.Backend
		what string
		ns   string
	)
	if ref.Kind == "*" {
		if b, err = s.Clusters.Lookup(in.Context); err != nil {
			return nil, accessAsk{}, err
		}
		attrs["resource"], attrs["group"], what = "*", "*", "*"
		if !in.AllNamespaces {
			ns = cmp.Or(in.Namespace, b.Namespace)
		}
	} else {
		var k registry.Kind
		if b, k, err = s.Clusters.Resolve(ctx, in.Context, ref.Kind); err != nil {
			return nil, accessAsk{}, err
		}
		attrs["resource"], attrs["group"], attrs["version"] = k.Resource, k.GVK.Group, k.GVK.Version
		what = k.GVR().GroupResource().String()
		ns = kube.NamespaceFor(b, k, in.Namespace, in.AllNamespaces)
	}
	if in.Subresource != "" {
		attrs["subresource"] = in.Subresource
		what += "/" + in.Subresource
	}
	if len(ref.Names) == 1 {
		attrs["name"] = ref.Names[0]
		what += fmt.Sprintf(" %q", ref.Names[0])
	}
	if ns != "" {
		attrs["namespace"] = ns
		what += " in namespace " + ns
	} else if in.AllNamespaces {
		what += " in all namespaces"
	}
	return b, accessAsk{field: "resourceAttributes", attrs: attrs, what: what}, nil
}

// listRules renders a SelfSubjectRulesReview: every rule the user has in
// a namespace, as kubectl auth can-i --list does.
func (s *Tools) listRules(ctx context.Context, in canIInput) (*mcp.CallToolResult, any, error) {
	b, err := s.Clusters.Lookup(in.Context)
	if err != nil {
		return nil, nil, err
	}
	ns := cmp.Or(in.Namespace, b.Namespace)
	review := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "authorization.k8s.io/v1",
		"kind":       "SelfSubjectRulesReview",
		"spec":       map[string]any{"namespace": ns},
	}}
	got, err := b.Dynamic.Resource(rulesReviews).Create(ctx, review, metav1.CreateOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("selfsubjectrulesreviews: %w", b.Explain(err))
	}
	var out strings.Builder
	fmt.Fprintf(&out, "Rules in namespace %s:\n", ns)
	var rows [][]string
	rules, _, _ := unstructured.NestedSlice(got.Object, "status", "resourceRules")
	for _, r := range rules {
		m, _ := r.(map[string]any)
		groups := strs(m["apiGroups"])
		var res []string
		for _, rs := range strs(m["resources"]) {
			for _, g := range groups {
				if g == "" {
					res = append(res, rs)
				} else {
					res = append(res, rs+"."+g)
				}
			}
		}
		rows = append(rows, []string{strings.Join(res, ", "), "", list(strs(m["resourceNames"])), list(strs(m["verbs"]))})
	}
	nonRes, _, _ := unstructured.NestedSlice(got.Object, "status", "nonResourceRules")
	for _, r := range nonRes {
		m, _ := r.(map[string]any)
		rows = append(rows, []string{"", list(strs(m["nonResourceURLs"])), "[]", list(strs(m["verbs"]))})
	}
	slices.SortFunc(rows, func(a, b []string) int { return strings.Compare(strings.Join(a, "\t"), strings.Join(b, "\t")) })
	out.WriteString(output.Columns([]string{"RESOURCES", "NON-RESOURCE URLS", "RESOURCE NAMES", "VERBS"}, rows))
	if inc, _, _ := unstructured.NestedBool(got.Object, "status", "incomplete"); inc {
		out.WriteString("\nThe list may be incomplete: the cluster's authorizer can't list every rule it would allow.\n")
	}
	if e, _, _ := unstructured.NestedString(got.Object, "status", "evaluationError"); e != "" {
		out.WriteString("Evaluation error: " + e + "\n")
	}
	if !s.Clusters.Writable(b.Name) {
		out.WriteString("\n" + s.writeGateNote(b.Name) + "\n")
	}
	return tools.Text(out.String()), nil, nil
}

// whoAmI is the auth_whoami tool.
func (s *Tools) whoAmI(ctx context.Context, _ *mcp.CallToolRequest, in whoAmIInput) (*mcp.CallToolResult, any, error) {
	b, err := s.Clusters.Lookup(in.Context)
	if err != nil {
		return nil, nil, err
	}
	var got *unstructured.Unstructured
	for _, version := range []string{"v1", "v1beta1"} {
		review := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "authentication.k8s.io/" + version,
			"kind":       "SelfSubjectReview",
		}}
		gvr := schema.GroupVersionResource{Group: "authentication.k8s.io", Version: version, Resource: "selfsubjectreviews"}
		got, err = b.Dynamic.Resource(gvr).Create(ctx, review, metav1.CreateOptions{})
		if !apierrors.IsNotFound(err) {
			break
		}
	}
	switch {
	case apierrors.IsNotFound(err):
		return nil, nil, errors.New("the API server doesn't serve SelfSubjectReview (Kubernetes 1.27 or older without the feature gate); use auth_can_i instead")
	case err != nil:
		return nil, nil, fmt.Errorf("selfsubjectreviews: %w", b.Explain(err))
	}

	var rows [][]string
	user, _, _ := unstructured.NestedMap(got.Object, "status", "userInfo")
	if v, _ := user["username"].(string); v != "" {
		rows = append(rows, []string{"Username", v})
	}
	if v, _ := user["uid"].(string); v != "" {
		rows = append(rows, []string{"UID", v})
	}
	if g := strs(user["groups"]); len(g) > 0 {
		rows = append(rows, []string{"Groups", list(g)})
	}
	extra, _ := user["extra"].(map[string]any)
	keys := make([]string, 0, len(extra))
	for k := range extra {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		rows = append(rows, []string{"Extra: " + k, list(strs(extra[k]))})
	}
	var out strings.Builder
	out.WriteString(output.Columns([]string{"ATTRIBUTE", "VALUE"}, rows))
	fmt.Fprintf(&out, "\nContext: %s (default namespace %s)\n", b.Name, cmp.Or(b.Namespace, "default"))
	if s.Clusters.Writable(b.Name) {
		out.WriteString("kubemcp writes: allowed\n")
	} else {
		out.WriteString("kubemcp writes: refused (" + s.writeGateNote(b.Name) + ")\n")
	}
	return tools.Text(out.String()), nil, nil
}

// writeGateNote explains why kubemcp won't write to a context. Dry runs
// persist nothing, so the gate lets them through.
func (s *Tools) writeGateNote(name string) string {
	if err := s.Clusters.CheckWritable(name); err != nil {
		return err.Error() + "; dryRun: true still works there"
	}
	return ""
}

func splitList(s string) []string {
	var out []string
	for p := range strings.SplitSeq(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func strs(v any) []string {
	items, _ := v.([]any)
	out := make([]string, 0, len(items))
	for _, i := range items {
		if s, ok := i.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func list(s []string) string { return "[" + strings.Join(s, " ") + "]" }
