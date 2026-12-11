package mcpserver

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

func TestEveryToolHasATitle(t *testing.T) {
	t.Parallel()
	e := newEnv(t, WithAllowWrite(true), WithToolPrefix("k8s_"))
	listed := e.tools(t)
	if len(listed) != len(tools.Titles) {
		t.Errorf("%d tools, %d titles", len(listed), len(tools.Titles))
	}
	for name, tool := range listed {
		if tool.Title == "" || tool.Title != tools.Titles[strings.TrimPrefix(name, "k8s_")] {
			t.Errorf("tool %s title = %q", name, tool.Title)
		}
	}
}

func TestServerIdentity(t *testing.T) {
	t.Parallel()
	e := newEnv(t, WithVersion("v1.2.3"))
	info := e.cs.InitializeResult().ServerInfo
	if info.Name != "kubemcp" || info.Version != "v1.2.3" || info.Description == "" || len(info.Icons) != 1 {
		t.Fatalf("server info = %+v", info)
	}
	icon := info.Icons[0]
	data, ok := strings.CutPrefix(icon.Source, "data:image/svg+xml;base64,")
	if !ok || icon.MIMEType != "image/svg+xml" {
		t.Fatalf("icon = %+v", icon)
	}
	svg, err := base64.StdEncoding.DecodeString(data)
	if err != nil || !strings.HasPrefix(string(svg), "<svg ") {
		t.Errorf("icon data = %q, %v", svg, err)
	}

	caps := e.cs.InitializeResult().Capabilities
	if wire, _ := json.Marshal(caps); strings.Contains(string(wire), `"logging"`) {
		t.Errorf("server advertises logging, which it doesn't use: %s", wire)
	}
	if caps.Tools == nil || caps.Prompts == nil || caps.Resources == nil || !caps.Resources.Subscribe || caps.Completions == nil {
		t.Errorf("capabilities = %+v", caps)
	}
}
