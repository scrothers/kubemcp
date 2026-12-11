package tools

import (
	"net/url"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/registry"
)

// Tool results that name objects carry resource links to their k8s://
// URIs, so clients can offer them as references to attach or open.

// MaxLinks caps the resource links one result carries.
const MaxLinks = 20

// queryURI returns the resource URI a query reads: an object, or a list
// with its selectors.
func queryURI(q kube.Query) string {
	u := kube.ContextURI(q.Backend.Name) + q.Path()
	if q.Name != "" {
		return u
	}
	v := url.Values{}
	if q.LabelSelector != "" {
		v.Set("labelSelector", q.LabelSelector)
	}
	if q.FieldSelector != "" {
		v.Set("fieldSelector", q.FieldSelector)
	}
	if len(v) > 0 {
		// Templates match %20, not the + Encode writes for a space.
		u += "?" + strings.ReplaceAll(v.Encode(), "+", "%20")
	}
	return u
}

// QueryLinks links each query's object or list.
func QueryLinks(qs []kube.Query) []mcp.Content {
	links := make([]mcp.Content, 0, min(len(qs), MaxLinks))
	for _, q := range qs[:min(len(qs), MaxLinks)] {
		if q.Name != "" {
			links = append(links, objectLink(q.Backend, q.Kind, q.Namespace, q.Name))
			continue
		}
		name := q.Kind.Resource
		if q.Namespace != "" {
			name += " in " + q.Namespace
		}
		links = append(links, &mcp.ResourceLink{URI: queryURI(q), Name: name, MIMEType: "text/plain"})
	}
	return links
}

func objectLink(b *kube.Backend, k registry.Kind, namespace, name string) *mcp.ResourceLink {
	return &mcp.ResourceLink{URI: kube.ObjectURI(b, k, namespace, name), Name: kube.KindRef(k) + "/" + name, MIMEType: kube.YAMLMIME}
}

// ObjectLinks links described objects.
func ObjectLinks(b *kube.Backend, kinds []registry.Kind, objs []*unstructured.Unstructured) []mcp.Content {
	links := make([]mcp.Content, 0, min(len(objs), MaxLinks))
	for i, obj := range objs[:min(len(objs), MaxLinks)] {
		links = append(links, objectLink(b, kinds[i], obj.GetNamespace(), obj.GetName()))
	}
	return links
}

// WithLinks appends links to a successful tool result.
func WithLinks(res *mcp.CallToolResult, links []mcp.Content) *mcp.CallToolResult {
	if res != nil && !res.IsError {
		res.Content = append(res.Content, links...)
	}
	return res
}
