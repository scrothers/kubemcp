package kubetest

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// echoQuery answers with body, its QUERY replaced by the request's query
// string.
func echoQuery(body string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, strings.ReplaceAll(body, "QUERY", r.URL.RawQuery)) //nolint:gosec // test fake; the query echoes back to the test that sent it
	}
}

// ResourceRoutes adds the routes resource reads and completions use:
// discovery documents, namespaces, an all-namespaces pod table and a pod
// log that echo their query, 150 configmaps in default, and configmaps in
// kube-system too large to read.
func ResourceRoutes(api *FakeAPI) {
	api.Route("GET json /version", `{"major":"1","minor":"37","gitVersion":"v1.37.0"}`)
	api.Route("GET json /api", `{"kind":"APIVersions","versions":["v1"]}`)
	api.Route("GET json /apis", `{"kind":"APIGroupList","groups":[{"name":"apps"}]}`)
	api.Route("GET json /apis/apps", `{"kind":"APIGroup","name":"apps","versions":[{"groupVersion":"apps/v1"}]}`)
	api.Route("GET json /api/v1", `{"kind":"APIResourceList","groupVersion":"v1","resources":[{"name":"pods"}]}`)
	api.Route("GET json /apis/apps/v1/namespaces/default/deployments/web/status", Deployment)
	api.Route("GET json /api/v1/namespaces/default", `{"kind":"Namespace","apiVersion":"v1","metadata":{"name":"default"}}`)
	api.Route("GET json /api/v1/namespaces", `{"kind":"NamespaceList","apiVersion":"v1","metadata":{},"items":[
	  {"metadata":{"name":"default"}},{"metadata":{"name":"kube-system"}}]}`)
	api.Handle("GET table /api/v1/pods", echoQuery(`{"kind":"Table","apiVersion":"meta.k8s.io/v1","metadata":{"continue":"tok/1"},
	  "columnDefinitions":[{"name":"Name","type":"string"},{"name":"Query","type":"string"}],
	  "rows":[{"cells":["api-1","QUERY"],"object":{"metadata":{"name":"api-1","namespace":"prod"}}}]}`))
	api.Handle("GET json /api/v1/namespaces/default/pods/web-1/log", echoQuery("log line\nquery: QUERY\n"))
	cms := make([]string, 0, 150)
	for i := range 150 {
		cms = append(cms, fmt.Sprintf(`{"metadata":{"name":"cm-%03d","namespace":"default"}}`, i))
	}
	api.Route("GET json /api/v1/namespaces/default/configmaps", `{"kind":"ConfigMapList","apiVersion":"v1","metadata":{},"items":[`+strings.Join(cms, ",")+`]}`)
	big := fmt.Sprintf(`{"metadata":{"name":"big"},"data":{"k":%q}}`, strings.Repeat("x", 100<<10))
	api.Route("GET json /api/v1/namespaces/kube-system/configmaps", `{"kind":"ConfigMapList","apiVersion":"v1","metadata":{},"items":[`+big+","+big+","+big+`]}`)
}

// ReadResource reads uri, checking it comes back as one private content,
// and returns its text and MIME type.
func ReadResource(t *testing.T, cs *mcp.ClientSession, uri string) (string, string, error) {
	t.Helper()
	res, err := cs.ReadResource(t.Context(), &mcp.ReadResourceParams{URI: uri})
	if err != nil {
		return "", "", err
	}
	if len(res.Contents) != 1 || res.Contents[0].URI != uri {
		t.Fatalf("ReadResource(%s) contents = %+v", uri, res.Contents)
	}
	if res.CacheScope != "private" {
		t.Errorf("ReadResource(%s) cacheScope = %q, want private", uri, res.CacheScope)
	}
	return res.Contents[0].Text, res.Contents[0].MIMEType, nil
}
