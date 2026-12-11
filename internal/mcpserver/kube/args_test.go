package kube_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

func TestParseResources(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in      string
		want    []kube.ResourceRef
		wantErr bool
	}{
		{in: "pods", want: []kube.ResourceRef{{Kind: "pods"}}},
		{in: "pods web-1 web-2", want: []kube.ResourceRef{{Kind: "pods", Names: []string{"web-1", "web-2"}}}},
		{in: "pods,svc", want: []kube.ResourceRef{{Kind: "pods"}, {Kind: "svc"}}},
		{in: " pod/a  svc/b pod/c ", want: []kube.ResourceRef{{Kind: "pod", Names: []string{"a", "c"}}, {Kind: "svc", Names: []string{"b"}}}},
		{in: "", wantErr: true},
		{in: "pods,svc web", wantErr: true},
		{in: "pod/a web", wantErr: true},
		{in: "pods,,svc", wantErr: true},
		{in: "pod/", wantErr: true},
		{in: "/a", wantErr: true},
		{in: "a/b/c", wantErr: true},
	}
	for _, tt := range tests {
		got, err := kube.ParseResources(tt.in)
		if (err != nil) != tt.wantErr {
			t.Errorf("parseResources(%q) error = %v, wantErr %v", tt.in, err, tt.wantErr)
			continue
		}
		if err != nil {
			if !errors.Is(err, kube.ErrArgs) {
				t.Errorf("parseResources(%q) error %v is not ErrArgs", tt.in, err)
			}
			continue
		}
		if !reflect.DeepEqual(got, tt.want) {
			t.Errorf("parseResources(%q) = %+v, want %+v", tt.in, got, tt.want)
		}
	}
}

func TestKindRef(t *testing.T) {
	t.Parallel()
	if got := kube.KindRef(kubetest.K("", "v1", "Pod", "pods", true)); got != "pod" {
		t.Errorf("kindRef(core) = %q", got)
	}
	if got := kube.KindRef(kubetest.K("apps", "v1", "Deployment", "deployments", true)); got != "deployment.apps" {
		t.Errorf("kindRef(apps) = %q", got)
	}
}
