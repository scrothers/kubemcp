package write

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
)

// debugPod serves pod "dbg": its GET reports the ephemeral container
// named in the last patch, in state (as JSON) after the first poll.
type debugPod struct {
	patches atomic.Int32 // real patches
	dryRuns atomic.Int32 // server-side dry-run patches
	name    atomic.Value // string
	gets    atomic.Int32
	state   string
	extra   string // more pod fields, e.g. annotations
	body    atomic.Value
}

func (d *debugPod) routes(e *env) {
	e.api.Handle("GET json /api/v1/namespaces/default/pods/dbg", func(w http.ResponseWriter, _ *http.Request) {
		statuses := ""
		if n, _ := d.name.Load().(string); n != "" && d.gets.Add(1) > 1 {
			statuses = fmt.Sprintf(`,"ephemeralContainerStatuses":[{"name":"other","state":{"running":{}}},{"name":%q,"state":%s}]`, n, d.state)
		}
		fmt.Fprintf(w, `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"dbg","namespace":"default"%s},
			"spec":{"containers":[{"name":"app"},{"name":"sidecar"}],"ephemeralContainers":[{"name":"old"}]},
			"status":{"phase":"Running"%s}}`, d.extra, statuses)
	})
	e.api.Handle("PATCH json /api/v1/namespaces/default/pods/dbg/ephemeralcontainers", func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.RawQuery, "dryRun=All") {
			d.dryRuns.Add(1)
		} else {
			d.patches.Add(1)
		}
		body, _ := io.ReadAll(r.Body)
		d.body.Store(string(body))
		var p struct {
			Spec struct {
				EphemeralContainers []struct{ Name string } `json:"ephemeralContainers"`
			} `json:"spec"`
		}
		_ = json.Unmarshal(body, &p)
		if len(p.Spec.EphemeralContainers) == 1 {
			d.name.Store(p.Spec.EphemeralContainers[0].Name)
		}
		_, _ = io.WriteString(w, `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"dbg"}}`)
	})
	e.api.Handle("GET json /api/v1/namespaces/default/pods/dbg/log", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "log of "+r.URL.Query().Get("container")+"\n")
	})
}

func fastPoll(b *tools.Base) { b.Poll = time.Millisecond }

func TestDebugRunning(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	d := &debugPod{state: `{"running":{}}`}
	d.routes(e)
	text, isErr := e.call(t, "debug", map[string]any{"resource": "pod/dbg"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, `Ephemeral container "debugger-`, "added to pod/dbg (target app)", "container=debugger-", "exec")
	body, _ := d.body.Load().(string)
	for _, want := range []string{`"image":"busybox:1.37"`, `"targetContainerName":"app"`, `"command":["sleep","3600"]`, `"SYS_PTRACE"`} {
		if !strings.Contains(body, want) {
			t.Errorf("patch lacks %s: %s", want, body)
		}
	}
}

func TestDebugCommand(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	d := &debugPod{state: `{"terminated":{"exitCode":3,"reason":"OOMKilled"}}`, extra: `,"annotations":{"kubectl.kubernetes.io/default-container":"sidecar"}`}
	d.routes(e)
	text, isErr := e.call(t, "debug", map[string]any{"resource": "dbg", "name": "probe", "image": "nicolaka/netshoot", "command": []string{"ss", "-tlnp"}, "profile": "netadmin"})
	if !isErr {
		t.Errorf("non-zero exit not an error: %s", text)
	}
	kubetest.WantContains(t, text, `"probe" added to pod/dbg (target sidecar)`, "exited with code 3 (OOMKilled)", "Output:\nlog of probe")
	body, _ := d.body.Load().(string)
	for _, want := range []string{`"command":["ss","-tlnp"]`, `"NET_ADMIN"`, `"image":"nicolaka/netshoot"`} {
		if !strings.Contains(body, want) {
			t.Errorf("patch lacks %s: %s", want, body)
		}
	}
}

func TestDebugCommandSucceeds(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	d := &debugPod{state: `{"terminated":{"exitCode":0,"reason":"Completed"}}`}
	d.routes(e)
	text, isErr := e.call(t, "debug", map[string]any{"resource": "dbg", "command": []string{"true"}, "profile": "baseline", "target": "sidecar"})
	if isErr {
		t.Fatal(text)
	}
	kubetest.WantContains(t, text, "(target sidecar)", "exited with code 0.")
	if body, _ := d.body.Load().(string); strings.Contains(body, "securityContext") {
		t.Errorf("baseline set a security context: %s", body)
	}
}

func TestDebugWaitingFails(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	d := &debugPod{state: `{"waiting":{"reason":"ErrImagePull","message":"no such image"}}`}
	d.routes(e)
	text, isErr := e.call(t, "debug", map[string]any{"resource": "dbg", "image": "nope:404", "profile": "restricted"})
	if !isErr {
		t.Fatalf("image pull failure not an error: %s", text)
	}
	kubetest.WantContains(t, text, "ErrImagePull: no such image")
	if body, _ := d.body.Load().(string); !strings.Contains(body, `"runAsNonRoot":true`) {
		t.Errorf("restricted profile: %s", body)
	}
}

func TestDebugTimesOut(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	d := &debugPod{state: `{"waiting":{"reason":"ContainerCreating"}}`}
	d.routes(e)
	text, isErr := e.call(t, "debug", map[string]any{"resource": "dbg", "timeout": "20ms"})
	if !isErr || !strings.Contains(text, "has not started after 20ms") {
		t.Errorf("timeout: %v %s", isErr, text)
	}
	text, _ = e.call(t, "debug", map[string]any{"resource": "dbg", "timeout": "20ms", "command": []string{"sleep", "9"}})
	kubetest.WantContains(t, text, "has not finished")
}

func TestDebugSysadminConfirms(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	d := &debugPod{state: `{"running":{}}`}
	d.routes(e)
	text, isErr := e.call(t, "debug", map[string]any{"resource": "dbg", "profile": "sysadmin", "confirm": false})
	kubetest.WantContains(t, text, "sysadmin debug container", "risk: privileged container")
	if !isErr || d.patches.Load() != 0 || d.dryRuns.Load() != 1 {
		t.Errorf("sysadmin without confirm: %v %s (%d patches, %d dry runs)", isErr, text, d.patches.Load(), d.dryRuns.Load())
	}
	if text, isErr = e.call(t, "debug", map[string]any{"resource": "dbg", "profile": "sysadmin", "confirm": true}); isErr {
		t.Fatal(text)
	}
	if body, _ := d.body.Load().(string); !strings.Contains(body, `"privileged":true`) {
		t.Errorf("sysadmin patch: %s", body)
	}
}

func TestDebugElicits(t *testing.T) {
	t.Parallel()
	e := newEnvWithClient(t, &clientOptions{
		ElicitationHandler: func(_ context.Context, _ *mcp.ElicitRequest) (*mcp.ElicitResult, error) {
			return &mcp.ElicitResult{Action: "decline"}, nil
		},
	}, fastPoll)
	d := &debugPod{state: `{"running":{}}`}
	d.routes(e)
	text, _ := e.call(t, "debug", map[string]any{"resource": "dbg", "profile": "sysadmin", "confirm": true})
	if !strings.Contains(text, "canceled") || d.patches.Load() != 0 {
		t.Errorf("declined sysadmin debug: %s (%d patches)", text, d.patches.Load())
	}
}

func TestDebugErrors(t *testing.T) {
	t.Parallel()
	e := newEnv(t, fastPoll)
	(&debugPod{state: `{"running":{}}`}).routes(e)
	e.api.Route("GET json /api/v1/namespaces/default/pods/done", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"done"},"spec":{"containers":[{"name":"a"}]},"status":{"phase":"Succeeded"}}`)
	e.api.Route("GET json /api/v1/namespaces/default/pods/empty", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"empty"},"spec":{},"status":{"phase":"Running"}}`)
	runToolCases(t, e, "debug", []toolCase{
		{Name: "bad profile", Args: map[string]any{"resource": "dbg", "profile": "root"}, WantErr: true, Want: []string{"profile \"root\""}},
		{Name: "bad timeout", Args: map[string]any{"resource": "dbg", "timeout": "soon"}, WantErr: true, Want: []string{"timeout"}},
		{Name: "bad target", Args: map[string]any{"resource": "dbg", "target": "nope"}, WantErr: true, Want: []string{"choose one of [app sidecar]"}},
		{Name: "name taken", Args: map[string]any{"resource": "dbg", "name": "old"}, WantErr: true, Want: []string{`already has a container named "old"`}},
		{Name: "completed pod", Args: map[string]any{"resource": "done"}, WantErr: true, Want: []string{"has completed"}},
		{Name: "no containers", Args: map[string]any{"resource": "empty"}, WantErr: true, Want: []string{"has no containers"}},
		{Name: "missing pod", Args: map[string]any{"resource": "gone"}, WantErr: true, Want: []string{"not found"}},
		{Name: "patch fails", Args: map[string]any{"resource": "web-1"}, WantErr: true, Want: []string{"not found"}},
		{Name: "unknown context", Args: map[string]any{"resource": "dbg", "context": "nope"}, WantErr: true},
		{Name: "no ephemeral containers", Args: map[string]any{"resource": "dbg", "context": "bare"}, WantErr: true},
	})
}
