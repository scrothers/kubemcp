package resources

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/yaml"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/output"
	"github.com/scrothers/kubemcp/internal/registry"
)

// Resources mirror the API server's paths under k8s://{context}: the URI
// of an object is its context plus its API path, e.g.
// k8s://kind-dev/apis/apps/v1/namespaces/default/deployments/web.

const (
	defaultURIListMax = 500
	listQuery         = "{?labelSelector,fieldSelector,limit,continue,output}"
	logQuery          = "{?container,tailLines,sinceSeconds,previous,timestamps}"
	changesQuery      = "{?since}"
)

// readableSubresources are the subresources a resource read may GET.
var readableSubresources = []string{"log", "scale", "status"}

// logParams are the pod log query parameters passed through to the API.
var logParams = []string{"container", "tailLines", "sinceSeconds", "previous", "timestamps"}

// listNote describes the list query parameters.
const listNote = "At most 500 rows unless limit is set; read again with continue for more. " +
	"output: wide (default), table, name, or yaml/json for full cleaned objects."

// errNotServed reports a path the cluster doesn't serve.
var errNotServed = errors.New("not served")

type uriTemplate struct{ name, path, description string }

// apiTemplates are written for the core group; the grouped forms replace
// /api/v1 with /apis/{group}/{version}.
var apiTemplates = []uriTemplate{
	{"list", "/api/v1/{resource}" + listQuery, "List a resource, cluster-scoped or across all namespaces, like kubectl get -o wide. " + listNote},
	{"object", "/api/v1/{resource}/{name}", "A cluster-scoped object, as cleaned YAML (managedFields dropped, Secret values redacted)."},
	{"subresource", "/api/v1/{resource}/{name}/{subresource}", "The status or scale subresource of a cluster-scoped object."},
	{"namespaced-list", "/api/v1/namespaces/{namespace}/{resource}" + listQuery, "List a namespaced resource in one namespace, like kubectl get -o wide. " + listNote},
	{"namespaced-object", "/api/v1/namespaces/{namespace}/{resource}/{name}", "A namespaced object, as cleaned YAML (managedFields dropped, Secret values redacted)."},
	{"namespaced-subresource", "/api/v1/namespaces/{namespace}/{resource}/{name}/{subresource}" + logQuery, "A pod's log (last 200 lines unless tailLines or sinceSeconds is set), or a namespaced object's status or scale."},
}

// Register adds the resource templates and the fixed discovery resources
// to srv, which also carries the change notifications.
func (s *Server) Register(srv *mcp.Server) {
	s.mcp = srv
	add := func(t uriTemplate) {
		s.mcp.AddResourceTemplate(&mcp.ResourceTemplate{
			Name:        t.name,
			URITemplate: kube.URIScheme + "{context}" + t.path,
			Description: t.description,
			MIMEType:    kube.YAMLMIME,
		}, s.readResource)
	}
	for _, t := range []uriTemplate{
		{"version", "/version", "The server's version."},
		{"core-versions", "/api", "Core API versions (discovery)."},
		{"core-resources", "/api/{version}", "Resources served in a core API version (discovery)."},
		{"groups", "/apis", "API groups and their versions (discovery)."},
		{"group", "/apis/{group}", "An API group's versions (discovery)."},
		{"group-resources", "/apis/{group}/{version}", "Resources served in a group version (discovery)."},
		crdTemplate,
	} {
		add(t)
	}
	for _, t := range apiTemplates {
		add(uriTemplate{"core-" + t.name, t.path, t.description})
		add(uriTemplate{t.name, strings.Replace(t.path, "/api/v1", "/apis/{group}/{version}", 1), t.description})
	}
	if s.Changes != nil {
		s.mcp.AddResourceTemplate(&mcp.ResourceTemplate{
			Name:        "changes",
			URITemplate: kube.URIScheme + "{context}/changes/{namespace}" + changesQuery,
			Description: "What changed in a namespace, oldest first: who edited which fields, rollouts with template diffs, Warning events, restarts, ConfigMap and Secret key edits (never values). since: 30m, 6h, 2d (default 1h, max 7d). Subscribe for an update when the namespace's workloads, Services, ConfigMaps or events change.",
			MIMEType:    "text/plain",
		}, s.readResource)
	}
	for _, b := range s.Clusters.All() {
		s.mcp.AddResource(&mcp.Resource{
			Name:        b.Name,
			Title:       b.Name + ": connection status",
			Description: "Whether kubemcp has reached this context: its state, the kinds discovered, the last error and any API groups failing discovery. Reading it doesn't connect the context.",
			URI:         kube.ContextURI(b.Name),
			MIMEType:    kube.YAMLMIME,
		}, s.readResource)
		for _, r := range []struct{ path, title string }{
			{"/version", "server version"},
			{"/api", "core API versions"},
			{"/apis", "API groups"},
		} {
			s.mcp.AddResource(&mcp.Resource{
				Name:     b.Name + r.path,
				Title:    b.Name + ": " + r.title,
				URI:      kube.ContextURI(b.Name) + r.path,
				MIMEType: kube.YAMLMIME,
			}, s.readResource)
		}
	}
}

// apiRef is a parsed k8s:// URI.
type apiRef struct {
	context string
	segs    []string // unescaped path segments
	query   url.Values
}

func parseURI(uri string) (apiRef, error) {
	rest, ok := strings.CutPrefix(uri, kube.URIScheme)
	if !ok {
		return apiRef{}, fmt.Errorf("%w: %q is not a %s URI", kube.ErrArgs, uri, kube.URIScheme)
	}
	rest, rawQuery, _ := strings.Cut(rest, "?")
	authority, path, _ := strings.Cut(rest, "/")
	var ref apiRef
	var err error
	if ref.context, err = url.PathUnescape(authority); err != nil {
		return apiRef{}, fmt.Errorf("%w: context in %q: %w", kube.ErrArgs, uri, err)
	}
	if ref.query, err = url.ParseQuery(rawQuery); err != nil {
		return apiRef{}, fmt.Errorf("%w: query in %q: %w", kube.ErrArgs, uri, err)
	}
	if path == "" {
		return ref, nil
	}
	for _, raw := range strings.Split(path, "/") {
		seg, err := url.PathUnescape(raw)
		if err != nil || seg == "" {
			return apiRef{}, fmt.Errorf("%w: bad path segment %q in %q", kube.ErrArgs, raw, uri)
		}
		ref.segs = append(ref.segs, seg)
	}
	return ref, nil
}

func (s *Server) readResource(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
	ctx, warnings := kube.CollectWarnings(ctx)
	res, err := s.read(ctx, req)
	note := warnings()
	switch {
	case note == "":
	case err != nil:
		err = fmt.Errorf("%w\n%s", err, note)
	case len(res.Contents) == 1:
		c := res.Contents[0]
		if c.MIMEType == kube.YAMLMIME {
			note = "# " + strings.ReplaceAll(note, "\n", "\n# ")
		}
		c.Text = note + "\n" + c.Text
	}
	return res, err
}

// read serves a resource read.
func (s *Server) read(ctx context.Context, req *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
	uri := req.Params.URI
	ref, err := parseURI(uri)
	if err != nil {
		return nil, err
	}
	if len(ref.segs) == 0 {
		// The context's status: reading it doesn't connect the context.
		b, err := s.Clusters.Lookup(ref.context)
		if err != nil {
			return nil, err
		}
		return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: uri, MIMEType: kube.YAMLMIME, Text: b.StatusReport()}}}, nil
	}
	b, err := s.Clusters.Backend(ctx, ref.context)
	if err != nil {
		return nil, err
	}
	body, mime, err := s.readRef(ctx, b, ref)
	if apierrors.IsNotFound(err) || errors.Is(err, errNotServed) {
		nf := mcp.ResourceNotFoundError(uri)
		if note := b.Catalog.Snapshot().FailureNote(); note != "" && errors.Is(err, errNotServed) {
			// Keep the not-found code; the note says why discovery may be stale.
			var je *jsonrpc.Error
			if errors.As(nf, &je) {
				je.Message += ": " + err.Error() + "\n  (" + note + ")"
			}
		}
		return nil, nf
	}
	if err != nil {
		return nil, err
	}
	if len(body) > kube.MaxOutputBytes {
		return nil, fmt.Errorf("%s is %d bytes, over the %d-byte limit; narrow it with limit, labelSelector or fieldSelector", uri, len(body), kube.MaxOutputBytes)
	}
	return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: uri, MIMEType: mime, Text: body}}}, nil
}

func (s *Server) readRef(ctx context.Context, b *kube.Backend, ref apiRef) (string, string, error) {
	segs := ref.segs
	switch {
	case len(segs) == 1 && segs[0] == "version":
		return discovery(ctx, b, "/version")
	case len(segs) == 1 && (segs[0] == "api" || segs[0] == "apis"):
		return discovery(ctx, b, "/"+segs[0])
	case len(segs) >= 2 && segs[0] == "api":
		return s.readGroupVersion(ctx, b, schema.GroupVersion{Version: segs[1]}, segs[2:], ref.query)
	case len(segs) == 2 && segs[0] == "apis":
		if !servesGroup(b.Catalog.Snapshot(), segs[1]) {
			return "", "", fmt.Errorf("group %s: %w", segs[1], errNotServed)
		}
		return discovery(ctx, b, "/apis/"+segs[1])
	case len(segs) == 2 && segs[0] == "crds":
		return s.readCRD(ctx, b, segs[1])
	case len(segs) == 2 && segs[0] == "changes" && s.Changes != nil:
		text, err := s.Changes(ctx, b.Name, segs[1], ref.query.Get("since"))
		return text, "text/plain", err
	case len(segs) >= 3 && segs[0] == "apis":
		return s.readGroupVersion(ctx, b, schema.GroupVersion{Group: segs[1], Version: segs[2]}, segs[3:], ref.query)
	}
	return "", "", fmt.Errorf("path /%s: %w", strings.Join(segs, "/"), errNotServed)
}

func servesGroup(snap *registry.Snapshot, group string) bool {
	return slices.ContainsFunc(snap.Kinds(), func(k registry.Kind) bool { return k.GVK.Group == group })
}

func servesGroupVersion(snap *registry.Snapshot, gv schema.GroupVersion) bool {
	return slices.ContainsFunc(snap.Kinds(), func(k registry.Kind) bool { return k.GVK.GroupVersion() == gv })
}

// discovery serves an API discovery document as YAML. Paths are fixed or
// built from served group and version names.
func discovery(ctx context.Context, b *kube.Backend, path string) (string, string, error) {
	raw, err := b.REST.Get().AbsPath(path).SetHeader("Accept", "application/json").Do(ctx).Raw()
	if err != nil {
		return "", "", fmt.Errorf("%s: %w", path, b.Explain(err))
	}
	out, err := yaml.JSONToYAML(raw)
	if err != nil {
		return "", "", fmt.Errorf("%s: %w", path, err)
	}
	return string(out), kube.YAMLMIME, nil
}

// apiTarget is an API path below a group version, resolved to a query.
type apiTarget struct {
	q           kube.Query
	subresource string
}

func (s *Server) readGroupVersion(ctx context.Context, b *kube.Backend, gv schema.GroupVersion, segs []string, params url.Values) (string, string, error) {
	snap := b.Catalog.Snapshot()
	if !servesGroupVersion(snap, gv) {
		return "", "", fmt.Errorf("%s: %w", gvPath(gv), errNotServed)
	}
	if len(segs) == 0 {
		return discovery(ctx, b, gvPath(gv))
	}
	t, err := resolveAPIPath(snap, gv, segs)
	if err != nil {
		return "", "", err
	}
	t.q.Backend = b
	switch {
	case t.subresource == "log":
		return s.readLog(ctx, t.q, params)
	case t.subresource != "" || t.q.Name != "":
		return s.readObject(ctx, t)
	default:
		return s.readList(ctx, t.q, params)
	}
}

func gvPath(gv schema.GroupVersion) string {
	if gv.Group == "" {
		return "/api/" + gv.Version
	}
	return "/apis/" + gv.Group + "/" + gv.Version
}

// resolveAPIPath interprets RESOURCE[/NAME[/SUB]], optionally after
// namespaces/NS, as the API server does: namespaces/NS/X is a namespaced
// list when X is a namespaced resource, and a subresource of the
// namespace otherwise.
func resolveAPIPath(snap *registry.Snapshot, gv schema.GroupVersion, segs []string) (apiTarget, error) {
	var ns string
	if len(segs) >= 3 && segs[0] == "namespaces" {
		if k, ok := snap.Lookup(gv.WithResource(segs[2])); len(segs) > 3 || ok && k.Namespaced {
			ns, segs = segs[1], segs[2:]
		}
	}
	if len(segs) > 3 {
		return apiTarget{}, fmt.Errorf("path %s/%s: %w", gvPath(gv), strings.Join(segs, "/"), errNotServed)
	}
	k, ok := snap.Lookup(gv.WithResource(segs[0]))
	if !ok {
		return apiTarget{}, fmt.Errorf("%s/%s: %w", gvPath(gv), segs[0], errNotServed)
	}
	t := apiTarget{q: kube.Query{Kind: k, Namespace: ns}}
	if len(segs) > 1 {
		t.q.Name = segs[1]
	}
	if len(segs) > 2 {
		t.subresource = segs[2]
	}
	return t, checkTarget(t)
}

func checkTarget(t apiTarget) error {
	k := t.q.Kind
	for what, v := range map[string]string{"namespace": t.q.Namespace, "name": t.q.Name} {
		if msgs := content.IsPathSegmentName(v); v != "" && len(msgs) > 0 {
			return fmt.Errorf("%w: %s %q: %s", kube.ErrArgs, what, v, strings.Join(msgs, "; "))
		}
	}
	switch {
	case t.q.Namespace != "" && !k.Namespaced:
		return fmt.Errorf("%w: %s are cluster-scoped; drop namespaces/%s from the path", kube.ErrArgs, k.Resource, t.q.Namespace)
	case t.q.Namespace == "" && t.q.Name != "" && k.Namespaced:
		return fmt.Errorf("%w: %s are namespaced; use .../namespaces/NAMESPACE/%s/%s", kube.ErrArgs, k.Resource, k.Resource, t.q.Name)
	case t.subresource == "":
		return nil
	case !slices.Contains(readableSubresources, t.subresource):
		return fmt.Errorf("%w: subresource %q can't be read as a resource (readable: %s)", kube.ErrArgs, t.subresource, strings.Join(readableSubresources, ", "))
	case !slices.Contains(k.Subresources, t.subresource):
		return fmt.Errorf("%s/%s: %w", k.Resource, t.subresource, errNotServed)
	}
	return nil
}

func (s *Server) readObject(ctx context.Context, t apiTarget) (string, string, error) {
	if !t.q.Kind.Supports("get") {
		return "", "", fmt.Errorf("%w: %s does not support get", kube.ErrArgs, t.q.Kind.Resource)
	}
	var sub []string
	if t.subresource != "" {
		sub = []string{t.subresource}
	}
	obj, err := t.q.Client().Get(ctx, t.q.Name, metav1.GetOptions{}, sub...)
	if err != nil {
		return "", "", fmt.Errorf("%s %s: %w", t.q.Kind.Resource, t.q.Name, t.q.Backend.Explain(err))
	}
	output.Clean(obj, s.RevealSecrets)
	out, err := output.Encode(obj.Object, output.FormatYAML)
	return out, kube.YAMLMIME, err
}

func (s *Server) readList(ctx context.Context, q kube.Query, params url.Values) (string, string, error) {
	if !q.Kind.Supports("list") {
		return "", "", fmt.Errorf("%w: %s does not support list", kube.ErrArgs, q.Kind.Resource)
	}
	opts := metav1.ListOptions{
		LabelSelector: params.Get("labelSelector"),
		FieldSelector: params.Get("fieldSelector"),
		Continue:      params.Get("continue"),
		Limit:         defaultURIListMax,
	}
	if l := params.Get("limit"); l != "" {
		n, err := strconv.ParseInt(l, 10, 64)
		if err != nil || n < 1 {
			return "", "", fmt.Errorf("%w: limit %q is not a positive number", kube.ErrArgs, l)
		}
		opts.Limit = n
	}
	format, err := output.ParseFormat(params.Get("output"), output.FormatWide, output.FormatWide, output.FormatTable, output.FormatName, output.FormatYAML, output.FormatJSON)
	if err != nil {
		return "", "", fmt.Errorf("%w: %w", kube.ErrArgs, err)
	}
	if format != output.FormatYAML && format != output.FormatJSON {
		q.LabelSelector, q.FieldSelector, q.Limit, q.Continue = opts.LabelSelector, opts.FieldSelector, opts.Limit, opts.Continue
		return s.readTable(ctx, q, format)
	}
	list, err := q.Client().List(ctx, opts)
	if err != nil {
		return "", "", fmt.Errorf("%s: %w", q.Kind.Resource, q.Backend.Explain(err))
	}
	items := make([]any, 0, len(list.Items))
	for i := range list.Items {
		output.Clean(&list.Items[i], s.RevealSecrets)
		items = append(items, list.Items[i].Object)
	}
	meta := map[string]any{}
	if c := list.GetContinue(); c != "" {
		meta["continue"] = c
	}
	mime := kube.YAMLMIME
	if format == output.FormatJSON {
		mime = "application/json"
	}
	out, err := output.Encode(map[string]any{
		"apiVersion": list.GetAPIVersion(), "kind": list.GetKind(), "metadata": meta, "items": items,
	}, format)
	return out, mime, err
}

// readTable renders a list as kubectl get does, from the server-side
// Table: wide by default, so CRDs show their printer columns too.
func (s *Server) readTable(ctx context.Context, q kube.Query, format output.Format) (string, string, error) {
	t, err := q.Table(ctx, s.Now())
	if err != nil {
		return "", "", err
	}
	allNamespaces := q.Kind.Namespaced && q.Namespace == ""
	var out strings.Builder
	if len(t.Rows) == 0 {
		out.WriteString("No resources found" + kube.ScopeSuffix(q.Namespace, allNamespaces) + ".\n")
	} else {
		out.WriteString(kube.RenderSection(q.Kind, t, format, false, allNamespaces))
	}
	if t.Continue != "" {
		out.WriteString("\nMore results: read again with continue=" + url.QueryEscape(t.Continue) + "\n")
	}
	return out.String(), "text/plain", nil
}

func (s *Server) readLog(ctx context.Context, q kube.Query, params url.Values) (string, string, error) {
	req := q.Backend.REST.Get().AbsPath(q.Path() + "/log")
	for _, p := range logParams {
		if v := params.Get(p); v != "" {
			req = req.Param(p, v)
		}
	}
	if params.Get("tailLines") == "" && params.Get("sinceSeconds") == "" {
		req = req.Param("tailLines", strconv.Itoa(kube.DefaultTailLines))
	}
	rc, err := req.Stream(ctx)
	if err != nil {
		return "", "", fmt.Errorf("pods %s log: %w", q.Name, q.Backend.Explain(err))
	}
	defer func() { _ = rc.Close() }() // a read-only stream: nothing to flush
	// Keep the newest lines: the server's limitBytes would keep the oldest.
	body, cut, err := kube.ReadTail(rc, kube.MaxOutputBytes-200)
	if err != nil {
		if len(body) == 0 {
			return "", "", fmt.Errorf("pods %s log: %w", q.Name, q.Backend.Explain(err))
		}
		// Keep what arrived before the stream broke.
		body = fmt.Appendf(body, "\n… log stream ended early: %v\n", q.Backend.Explain(err))
	}
	if cut {
		return fmt.Sprintf("… earlier lines dropped: showing the newest %d bytes; narrow with tailLines or sinceSeconds.\n", len(body)) + string(body), "text/plain", nil
	}
	return string(body), "text/plain", nil
}
