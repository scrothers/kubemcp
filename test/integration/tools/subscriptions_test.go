//go:build integration

package tools_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// TestSubscriptions subscribes to an object and to a discovery URI, and
// expects updates when the cluster changes them.
func TestSubscriptions(t *testing.T) {
	s := newStack(t)
	updates := make(chan string, 16)
	cs := s.connect(t, &mcp.ClientOptions{
		ResourceUpdatedHandler: func(_ context.Context, req *mcp.ResourceUpdatedNotificationRequest) { updates <- req.Params.URI },
	})
	await := func(uri string) {
		t.Helper()
		deadline := time.After(waitTimeout)
		for {
			select {
			case got := <-updates:
				if got == uri {
					return
				}
			case <-deadline:
				t.Fatalf("no update for %s", uri)
			}
		}
	}

	name := fmt.Sprintf("it-sub-%d", time.Now().UnixNano())
	cms := s.c.Dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("default")
	cm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": name}, "data": map[string]any{"a": "1"},
	}}
	if _, err := cms.Create(t.Context(), cm, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create configmap: %v", err)
	}
	cleanupDelete(t, cms, name, metav1.DeleteOptions{})

	uri := "k8s://" + s.c.Name + "/api/v1/namespaces/default/configmaps/" + name
	if err := cs.Subscribe(t.Context(), &mcp.SubscribeParams{URI: uri}); err != nil {
		t.Fatal(err)
	}
	// The watch starts asynchronously; keep changing the object until an
	// update arrives.
	for i := 0; ; i++ {
		patch := fmt.Appendf(nil, `{"data":{"a":"%d"}}`, i)
		if _, err := cms.Patch(t.Context(), name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
			t.Fatalf("patch: %v", err)
		}
		select {
		case got := <-updates:
			if got != uri {
				t.Fatalf("update for %s, want %s", got, uri)
			}
		case <-time.After(1500 * time.Millisecond):
			if i < 5 {
				continue
			}
			t.Fatalf("no update for %s", uri)
		}
		break
	}

	// A new CRD changes its group's discovery document.
	group := fmt.Sprintf("sub%d.kubemcp.test", time.Now().UnixNano())
	groupURI := "k8s://" + s.c.Name + "/apis/" + group
	// Subscribe registers its catalog subscription before it returns, so
	// the CRD below can't be created too early to be seen.
	if err := cs.Subscribe(t.Context(), &mcp.SubscribeParams{URI: groupURI}); err != nil {
		t.Fatal(err)
	}
	crds := s.c.Dynamic.Resource(crdGVR)
	if _, err := crds.Create(t.Context(), widgetCRD(group), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create CRD: %v", err)
	}
	cleanupDelete(t, crds, "widgets."+group, metav1.DeleteOptions{})
	await(groupURI)
}
