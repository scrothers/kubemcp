package kube

import (
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scrothers/kubemcp/internal/output"
	"github.com/scrothers/kubemcp/internal/registry"
)

// URIScheme is the scheme of kubemcp's resource URIs. The URI of an object
// is its context plus its API path, e.g.
// k8s://kind-dev/apis/apps/v1/namespaces/default/deployments/web.
const URIScheme = "k8s://"

// YAMLMIME is the MIME type of objects read as resources.
const YAMLMIME = "application/yaml"

// ContextURI returns k8s://CONTEXT with the context percent-encoded.
func ContextURI(name string) string {
	var b strings.Builder
	b.WriteString(URIScheme)
	for i := range len(name) {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("-._~", c) >= 0 {
			b.WriteByte(c)
		} else {
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// ObjectURI returns the resource URI of an object.
func ObjectURI(b *Backend, k registry.Kind, namespace, name string) string {
	return ContextURI(b.Name) + Query{Kind: k, Namespace: namespace, Name: name}.Path()
}

// RenderSection renders one kind's table as kubectl get does: name output
// as TYPE/NAME lines, otherwise a table, with TYPE/ prefixed names when
// several kinds are shown together.
func RenderSection(k registry.Kind, t *metav1.Table, format output.Format, prefixType, showNS bool) string {
	if format == output.FormatName {
		var b strings.Builder
		for _, row := range t.Rows {
			b.WriteString(KindRef(k) + "/" + RowName(row) + "\n")
		}
		return b.String()
	}
	if prefixType {
		for i, row := range t.Rows {
			if len(row.Cells) > 0 {
				t.Rows[i].Cells[0] = KindRef(k) + "/" + output.Cell(row.Cells[0])
			}
		}
	}
	return output.Table(t, output.TableOptions{Wide: format == output.FormatWide, Namespace: showNS})
}

// ScopeSuffix phrases the namespace part of kubectl's "No resources found
// in X namespace.".
func ScopeSuffix(ns string, allNamespaces bool) string {
	if allNamespaces || ns == "" {
		return ""
	}
	return " in " + ns + " namespace"
}
