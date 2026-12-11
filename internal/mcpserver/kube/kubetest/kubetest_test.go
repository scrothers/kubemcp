package kubetest

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/registry"
)

func TestFakeAPI(t *testing.T) {
	t.Parallel()
	api := NewFakeAPI(t)
	api.Route("GET json /x", `{"ok":true}`)
	api.Handle("POST json /y", func(w http.ResponseWriter, _ *http.Request) {
		WriteStatus(w, http.StatusConflict, "AlreadyExists", "exists")
	})
	get := func(method, path, accept string) (int, string) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, api.URL+path, strings.NewReader("body"))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept", accept)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var b strings.Builder
		buf := make([]byte, 512)
		for {
			n, err := resp.Body.Read(buf)
			b.Write(buf[:n])
			if err != nil {
				break
			}
		}
		return resp.StatusCode, b.String()
	}
	if code, body := get(http.MethodGet, "/x", ""); code != http.StatusOK || body != `{"ok":true}` {
		t.Errorf("route = %d %s", code, body)
	}
	if code, body := get(http.MethodGet, "/api/v1/namespaces/default/pods", "as=Table"); code != http.StatusOK || !strings.Contains(body, `"Table"`) {
		t.Errorf("table route = %d %s", code, body)
	}
	if code, body := get(http.MethodPost, "/y", ""); code != http.StatusConflict || !strings.Contains(body, "AlreadyExists") {
		t.Errorf("handler = %d %s", code, body)
	}
	if code, _ := get(http.MethodGet, "/missing", ""); code != http.StatusNotFound {
		t.Errorf("missing = %d", code)
	}
	if code, _ := get(http.MethodGet, "/x?continue=boom", ""); code != http.StatusInternalServerError {
		t.Errorf("boom = %d", code)
	}
	rec := api.Recorded()
	if len(rec) != 1 || rec[0].Method != http.MethodPost || rec[0].Body != "body" {
		t.Errorf("Recorded() = %+v", rec)
	}
}

func TestFakeCatalog(t *testing.T) {
	t.Parallel()
	c := NewFakeCatalog(TestKinds()...)
	if c.Snapshot().Len() != len(TestKinds()) {
		t.Errorf("snapshot has %d kinds", c.Snapshot().Len())
	}
	c.SetSnapshot(registry.NewSnapshot(2))
	if c.Snapshot().Generation != 2 {
		t.Error("SetSnapshot ignored")
	}
	ch, stop := c.Subscribe()
	defer stop()
	c.Publish(registry.Change{})
	<-ch
	if k := K("a", "v1", "X", "xs", false, WithSource(registry.SourceCRD)); k.Source != registry.SourceCRD || k.Singular != "x" {
		t.Errorf("K = %+v", k)
	}
}

type echoIn struct {
	Fail bool `json:"fail,omitempty"`
}

func TestMCPHelpers(t *testing.T) {
	t.Parallel()
	api := NewFakeAPI(t)
	if c := Clusters(t, api); len(c.All()) != 3 {
		t.Errorf("Clusters = %d backends", len(c.All()))
	}
	srv := mcp.NewServer(&mcp.Implementation{Name: "t", Version: "0"}, nil)
	mcp.AddTool(srv, &mcp.Tool{Name: "echo"}, func(_ context.Context, _ *mcp.CallToolRequest, in echoIn) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{IsError: in.Fail, Content: []mcp.Content{&mcp.TextContent{Text: "hello"}}}, nil, nil
	})
	cs := Connect(t, srv, nil)
	if _, ok := Tools(t, cs)["echo"]; !ok {
		t.Error("Tools() lacks echo")
	}
	RunToolCases(t, cs, "echo", []ToolCase{
		{Name: "ok", Want: []string{"hello"}, NotWant: []string{"bye"}},
		{Name: "error", Args: map[string]any{"fail": true}, WantErr: true},
	})
}

func TestProgressLog(t *testing.T) {
	t.Parallel()
	srv := mcp.NewServer(&mcp.Implementation{Name: "t", Version: "0"}, nil)
	mcp.AddTool(srv, &mcp.Tool{Name: "tick"}, func(ctx context.Context, req *mcp.CallToolRequest, _ echoIn) (*mcp.CallToolResult, any, error) {
		for i, p := range []float64{1, 2, 1} {
			_ = req.Session.NotifyProgress(ctx, &mcp.ProgressNotificationParams{ProgressToken: req.Params.GetProgressToken(), Progress: p, Message: string(rune('a' + i))})
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}, nil, nil
	})
	log := &ProgressLog{}
	cs := Connect(t, srv, &mcp.ClientOptions{ProgressNotificationHandler: log.Handle})
	if got := CallWithProgress(t, cs, "tick", nil); got != "ok" {
		t.Errorf("result = %q", got)
	}
	// Notifications are delivered asynchronously; wait for all three.
	deadline := time.Now().Add(time.Second)
	for strings.Count(log.Messages(), "\n") < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if log.Messages() != "a\nb\nc" || !strings.Contains(log.Bad(), "backwards at c") {
		t.Errorf("messages %q, bad %q", log.Messages(), log.Bad())
	}
}

func TestResourceRoutes(t *testing.T) {
	t.Parallel()
	api := NewFakeAPI(t)
	ResourceRoutes(api)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, api.URL+"/api/v1/namespaces/default/pods/web-1/log?tailLines=3", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	WantContains(t, string(body), "log line", "query: tailLines=3")

	srv := mcp.NewServer(&mcp.Implementation{Name: "t", Version: "0"}, &mcp.ServerOptions{
		SetCacheable: func(_ context.Context, _ mcp.Request, c *mcp.Cacheable) { c.CacheScope = "private" },
	})
	srv.AddResource(&mcp.Resource{URI: "k8s://x/version", Name: "version"}, func(context.Context, *mcp.ReadResourceRequest) (*mcp.ReadResourceResult, error) {
		return &mcp.ReadResourceResult{Contents: []*mcp.ResourceContents{{URI: "k8s://x/version", MIMEType: "text/plain", Text: "v1"}}}, nil
	})
	cs := Connect(t, srv, nil)
	if text, mime, err := ReadResource(t, cs, "k8s://x/version"); err != nil || text != "v1" || mime != "text/plain" {
		t.Errorf("ReadResource = %q, %q, %v", text, mime, err)
	}
	if _, _, err := ReadResource(t, cs, "k8s://x/nope"); err == nil {
		t.Error("reading an unknown resource succeeded")
	}
}

func TestRolloutRoutes(t *testing.T) {
	t.Parallel()
	api := NewFakeAPI(t)
	RolloutRoutes(api)
	for path, want := range map[string]string{
		"/apis/apps/v1/namespaces/default/deployments/app":     `"deployment.kubernetes.io/revision": "2"`,
		"/apis/apps/v1/namespaces/default/deployments/frozen":  `"paused": true`,
		"/apis/apps/v1/namespaces/default/replicasets":         `"pod-template-hash": "h1"`,
		"/apis/apps/v1/namespaces/default/statefulsets/db":     `"updateRevision": "db-2"`,
		"/apis/apps/v1/namespaces/default/controllerrevisions": `"$patch": "replace"`,
	} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, api.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if !strings.Contains(string(body), want) {
			t.Errorf("GET %s lacks %s:\n%s", path, want, body)
		}
	}
}
