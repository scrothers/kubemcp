package resources

import (
	"slices"
	"strings"
	"testing"
)

func TestComplete(t *testing.T) {
	t.Parallel()
	e := newResourceEnv(t)
	const (
		coreObj   = "k8s://{context}/api/v1/namespaces/{namespace}/{resource}/{name}"
		coreSub   = coreObj + "/{subresource}{?container,tailLines,sinceSeconds,previous,timestamps}"
		groupList = "k8s://{context}/apis/{group}/{version}/{resource}{?labelSelector,fieldSelector,limit,continue}"
		groupObj  = "k8s://{context}/apis/{group}/{version}/namespaces/{namespace}/{resource}/{name}"
		clustObj  = "k8s://{context}/api/v1/{resource}/{name}"
		coreList  = "k8s://{context}/api/v1/{resource}{?labelSelector,fieldSelector,limit,continue}"
	)
	cases := []struct {
		name, uri, arg, prefix string
		args                   map[string]string
		want                   []string
		count                  int
	}{
		{name: "context", uri: coreObj, arg: "context", want: []string{"bare", "empty", "kind-test"}},
		{name: "group", uri: groupList, arg: "group", prefix: "a", want: []string{"apiextensions.k8s.io", "apps"}},
		{name: "version", uri: groupList, arg: "version", args: map[string]string{"group": "example.com"}, want: []string{"v1", "v1beta1"}},
		{name: "core version", uri: "k8s://{context}/api/{version}", arg: "version", want: []string{"v1"}},
		{name: "namespaced resources", uri: coreObj, arg: "resource", prefix: "p", want: []string{"persistentvolumeclaims", "pods"}},
		{name: "cluster resources", uri: clustObj, arg: "resource", want: []string{"namespaces", "nodes"}},
		{name: "list resources", uri: coreList, arg: "resource", prefix: "n", want: []string{"namespaces", "nodes"}},
		{name: "list resources all ns", uri: coreList, arg: "resource", prefix: "po", want: []string{"pods"}},
		{name: "grouped resources", uri: groupObj, arg: "resource", args: map[string]string{"group": "apps", "version": "v1"}, want: []string{"controllerrevisions", "daemonsets", "deployments", "replicasets", "statefulsets"}},
		{name: "namespace", uri: coreObj, arg: "namespace", want: []string{"default", "kube-system"}},
		{name: "name", uri: coreObj, arg: "name", args: map[string]string{"namespace": "default", "resource": "pods"}, want: []string{"web-1"}},
		{name: "many names", uri: coreObj, arg: "name", args: map[string]string{"namespace": "default", "resource": "configmaps"}, count: 150},
		{name: "subresource", uri: coreSub, arg: "subresource", args: map[string]string{"resource": "pods"}, want: []string{"log", "status"}},
		{name: "container", uri: coreSub, arg: "container", args: map[string]string{"namespace": "default", "name": "multi"}, want: []string{"app", "init", "sidecar"}},
		{name: "unknown context", uri: coreObj, arg: "resource", args: map[string]string{"context": "nope"}},
		{name: "unknown resource name", uri: coreObj, arg: "name", args: map[string]string{"resource": "nope"}},
		{name: "list fails", uri: coreObj, arg: "name", args: map[string]string{"namespace": "default", "resource": "secrets"}},
		{name: "no pod", uri: coreSub, arg: "container", args: map[string]string{"name": "gone"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := e.srv.Complete(t.Context(), tc.uri, tc.arg, tc.args)
			got = slices.DeleteFunc(got, func(v string) bool { return !strings.HasPrefix(v, tc.prefix) })
			slices.Sort(got)
			got = slices.Compact(got)
			if tc.count > 0 {
				if len(got) != tc.count {
					t.Errorf("%d values, want %d", len(got), tc.count)
				}
				return
			}
			if !slices.Equal(got, tc.want) && (len(got) != 0 || len(tc.want) != 0) {
				t.Errorf("values = %v, want %v", got, tc.want)
			}
		})
	}
}
