//go:build integration

// Package tools_test runs kubemcp in-process against a real cluster: the
// tools follow the cluster's API surface, and writes behave as kubectl's.
//
// Run with `make test-integration`, which creates or reuses the kind cluster
// kubemcp-it and points KUBEMCP_KUBECONFIG at its kubeconfig.
package tools_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/openapi"

	"github.com/scrothers/kubemcp/internal/cluster"
	"github.com/scrothers/kubemcp/internal/mcpserver"
	"github.com/scrothers/kubemcp/internal/registry"
	kschema "github.com/scrothers/kubemcp/internal/schema"
)

const waitTimeout = 15 * time.Second

var crdGVR = schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"}

type stack struct {
	c   *cluster.Cluster
	srv *mcpserver.Server
	cs  *mcp.ClientSession
}

// connect opens another client session on the stack's server.
func (s *stack) connect(t *testing.T, opts *mcp.ClientOptions) *mcp.ClientSession {
	t.Helper()
	ct, st := mcp.NewInMemoryTransports()
	if _, err := s.srv.MCP().Connect(t.Context(), st, nil); err != nil {
		t.Fatalf("server connect: %v", err)
	}
	cs, err := mcp.NewClient(&mcp.Implementation{Name: "it"}, opts).Connect(t.Context(), ct, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = cs.Close() })
	return cs
}

// newStack starts registry, server and an MCP client against the cluster.
func newStack(t *testing.T, opts ...mcpserver.Option) *stack {
	t.Helper()
	path := os.Getenv("KUBEMCP_KUBECONFIG")
	if path == "" {
		t.Fatalf("KUBEMCP_KUBECONFIG unset; run make test-integration")
	}
	set, err := cluster.Load(cluster.WithKubeconfig(path))
	if err != nil {
		t.Fatalf("cluster unreachable: %v", err)
	}
	c, _ := set.Get("")
	if _, err := c.Discovery.ServerVersion(); err != nil {
		t.Fatalf("cluster unreachable: %v", err)
	}

	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	reg := registry.New(c.Name, c.Discovery, c.Dynamic, registry.WithLogger(quiet), registry.WithMetadata(c.Metadata),
		registry.WithDebounce(100*time.Millisecond, time.Second), registry.WithRetry(250*time.Millisecond))
	go func() { _ = reg.Run(ctx) }()
	select {
	case <-reg.Ready():
	case <-time.After(waitTimeout):
		t.Fatal("registry not ready")
	}

	srv, err := mcpserver.New([]*mcpserver.Backend{{
		Name: c.Name, Namespace: c.Namespace, Dynamic: c.Dynamic, REST: c.REST(), Catalog: reg,
		Schemas: kschema.New(openapi.NewClientWithContext(c.REST())), Config: c.Config,
	}}, append([]mcpserver.Option{mcpserver.WithLogger(quiet)}, opts...)...)
	if err != nil {
		t.Fatalf("mcpserver.New: %v", err)
	}

	t.Cleanup(srv.Close)
	s := &stack{c: c, srv: srv}
	ct, st := mcp.NewInMemoryTransports()
	if _, err := srv.MCP().Connect(ctx, st, nil); err != nil {
		t.Fatalf("server connect: %v", err)
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "it"}, nil)
	s.cs, err = client.Connect(ctx, ct, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = s.cs.Close() })
	return s
}

// call invokes a tool and fails the test if it reports an error.
func (s *stack) call(t *testing.T, tool string, args map[string]any) string {
	t.Helper()
	got, isErr := s.try(t, tool, args)
	if isErr {
		t.Fatalf("%s(%v) failed: %s", tool, args, got)
	}
	return got
}

// try invokes a tool and returns its text and whether it reported an error.
func (s *stack) try(t *testing.T, tool string, args map[string]any) (string, bool) {
	t.Helper()
	// The test client cannot be asked, so every object-mutating write
	// carries the explicit confirmation a real client would elicit.
	switch tool {
	case "apply", "create", "patch", "scale", "label", "annotate", "delete", "drain", "cordon", "uncordon", "debug", "rollout":
		if _, set := args["confirm"]; !set {
			args = maps.Clone(args)
			args["confirm"] = true
		}
	}
	res, err := s.cs.CallTool(t.Context(), &mcp.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatalf("CallTool(%s): %v", tool, err)
	}
	var b strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(*mcp.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String(), res.IsError
}

// waitServed polls api_resources until the group's kinds are (or are no
// longer) served.
func (s *stack) waitServed(t *testing.T, group string, want bool) {
	t.Helper()
	deadline := time.Now().Add(waitTimeout)
	for {
		got := s.call(t, "api_resources", map[string]any{"apiGroup": group})
		if served := !strings.Contains(got, "No resources found."); served == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("group %s served=%v never became %v", group, !want, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// cleanupDelete deletes an object when the test ends. t.Context() is
// canceled before cleanups run, so the delete gets its own deadline.
func cleanupDelete(t *testing.T, res dynamic.ResourceInterface, name string, opts metav1.DeleteOptions) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), waitTimeout)
		defer cancel()
		if err := res.Delete(ctx, name, opts); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("cleanup: delete %s: %v", name, err)
		}
	})
}

func wantContains(t *testing.T, got string, wants ...string) {
	t.Helper()
	for _, w := range wants {
		if !strings.Contains(got, w) {
			t.Errorf("output missing %q:\n%s", w, got)
		}
	}
}

func TestBuiltinsServed(t *testing.T) {
	s := newStack(t)
	got := s.call(t, "get", map[string]any{"resource": "po", "namespace": "kube-system"})
	wantContains(t, got, "NAME", "READY", "STATUS", "kube-apiserver")

	got = s.call(t, "get", map[string]any{"resource": "deploy/coredns svc/kube-dns", "namespace": "kube-system"})
	wantContains(t, got, "deployment.apps/coredns", "service/kube-dns")

	got = s.call(t, "api_resources", map[string]any{"apiGroup": "apps", "output": "wide"})
	wantContains(t, got, "deployments", "deploy", "apps/v1", "builtin")

	got = s.call(t, "explain", map[string]any{"resource": "deploy.spec.strategy"})
	wantContains(t, got, "FIELD:    spec.strategy <object>", "rollingUpdate")
}

// widgetCRD returns a CRD in a group unique to this run, so leftovers from
// an aborted run can't interfere.
func widgetCRD(group string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1",
		"kind":       "CustomResourceDefinition",
		"metadata":   map[string]any{"name": "widgets." + group},
		"spec": map[string]any{
			"group": group,
			"scope": "Namespaced",
			"names": map[string]any{"plural": "widgets", "singular": "widget", "kind": "Widget", "shortNames": []any{"wdg"}},
			"versions": []any{map[string]any{
				"name": "v1", "served": true, "storage": true,
				"additionalPrinterColumns": []any{
					map[string]any{"name": "Color", "type": "string", "jsonPath": ".spec.color"},
				},
				"schema": map[string]any{"openAPIV3Schema": map[string]any{
					"type": "object",
					"properties": map[string]any{
						"spec": map[string]any{
							"type": "object",
							"properties": map[string]any{
								"color": map[string]any{"type": "string", "description": "Paint color of the widget."},
								"size":  map[string]any{"type": "integer"},
							},
						},
					},
				}},
			}},
		},
	}}
}

func TestCRDLifecycle(t *testing.T) {
	group := fmt.Sprintf("it%d.example.com", time.Now().UnixNano())
	s := newStack(t)
	crds := s.c.Dynamic.Resource(crdGVR)

	s.waitServed(t, group, false)
	if _, err := crds.Create(t.Context(), widgetCRD(group), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create CRD: %v", err)
	}
	cleanupDelete(t, crds, "widgets."+group, metav1.DeleteOptions{})

	start := time.Now()
	s.waitServed(t, group, true)
	t.Logf("kind served %v after CRD creation", time.Since(start).Round(time.Millisecond))

	got := s.call(t, "api_resources", map[string]any{"apiGroup": group, "output": "wide"})
	wantContains(t, got, "widgets", "wdg", group+"/v1", "crd")

	// OpenAPI for a new CRD is published a second or so after discovery.
	explainArgs := map[string]any{"resource": "wdg", "depth": 2}
	deadline := time.Now().Add(waitTimeout)
	for got = s.call(t, "explain", explainArgs); strings.Contains(got, "Retry shortly") && time.Now().Before(deadline); {
		time.Sleep(250 * time.Millisecond)
		got = s.call(t, "explain", explainArgs)
	}
	t.Logf("schema published %v after CRD creation", time.Since(start).Round(time.Millisecond))
	wantContains(t, got, "COLUMNS:  Color", "color <string>", "Paint color of the widget.")

	widgets := s.c.Dynamic.Resource(schema.GroupVersionResource{Group: group, Version: "v1", Resource: "widgets"}).Namespace("default")
	w := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": group + "/v1", "kind": "Widget",
		"metadata": map[string]any{"name": "blue-one"},
		"spec":     map[string]any{"color": "blue", "size": 3},
	}}
	if _, err := widgets.Create(t.Context(), w, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create widget: %v", err)
	}
	got = s.call(t, "get", map[string]any{"resource": "widgets." + group})
	wantContains(t, got, "COLOR", "blue-one", "blue")

	if err := crds.Delete(t.Context(), "widgets."+group, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete CRD: %v", err)
	}
	start = time.Now()
	s.waitServed(t, group, false)
	t.Logf("kind gone %v after CRD deletion", time.Since(start).Round(time.Millisecond))
}
