//go:build integration

package tools_test

import (
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func (s *stack) read(t *testing.T, uri string) string {
	t.Helper()
	res, err := s.cs.ReadResource(t.Context(), &mcp.ReadResourceParams{URI: uri})
	if err != nil {
		t.Fatalf("read %s: %v", uri, err)
	}
	return res.Contents[0].Text
}

// TestResources reads the cluster through k8s:// URIs that mirror API
// paths, against the real API server.
func TestResources(t *testing.T) {
	s := newStack(t)
	base := "k8s://" + s.c.Name

	wantContains(t, s.read(t, base+"/version"), "gitVersion: v1.")
	wantContains(t, s.read(t, base+"/apis"), "kind: APIGroupList", "name: apps")
	wantContains(t, s.read(t, base+"/apis/apps/v1"), "kind: APIResourceList", "name: deployments")
	wantContains(t, s.read(t, base+"/api/v1/namespaces/kube-system"), "kind: Namespace", "name: kube-system")

	got := s.read(t, base+"/apis/apps/v1/namespaces/kube-system/deployments/coredns")
	wantContains(t, got, "kind: Deployment", "name: coredns")
	if strings.Contains(got, "managedFields") {
		t.Error("object read kept managedFields")
	}
	wantContains(t, s.read(t, base+"/apis/apps/v1/namespaces/kube-system/deployments/coredns/scale"), "kind: Scale", "replicas:")

	pods := s.read(t, base+"/api/v1/namespaces/kube-system/pods?labelSelector=k8s-app%3Dkube-dns&limit=1")
	wantContains(t, pods, "NAME", "READY", "STATUS", "IP", "NODE", "coredns-", "More results: read again with continue=")
	wantContains(t, s.read(t, base+"/api/v1/pods?limit=1"), "NAMESPACE")
	wantContains(t, s.read(t, base+"/api/v1/namespaces/kube-system/pods?labelSelector=k8s-app%3Dkube-dns&output=yaml"), "kind: PodList")
	name := pods[strings.Index(pods, "coredns-"):]
	name = name[:strings.IndexByte(name, ' ')]
	s.read(t, base+"/api/v1/namespaces/kube-system/pods/"+name+"/log?tailLines=5") // fails the test on error

	if _, err := s.cs.ReadResource(t.Context(), &mcp.ReadResourceParams{URI: base + "/api/v1/namespaces/default/pods/does-not-exist"}); err == nil {
		t.Error("missing pod read succeeded")
	}

	res, err := s.cs.Complete(t.Context(), &mcp.CompleteParams{
		Ref:      &mcp.CompleteReference{Type: "ref/resource", URI: "k8s://{context}/apis/{group}/{version}/namespaces/{namespace}/{resource}/{name}"},
		Argument: mcp.CompleteParamsArgument{Name: "name", Value: "core"},
		Context:  &mcp.CompleteContext{Arguments: map[string]string{"group": "apps", "version": "v1", "namespace": "kube-system", "resource": "deployments"}},
	})
	if err != nil || len(res.Completion.Values) != 1 || res.Completion.Values[0] != "coredns" {
		t.Errorf("name completion = %+v, %v", res, err)
	}
}
