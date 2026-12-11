package write

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/portforward"
	utilexec "k8s.io/client-go/util/exec"
)

// fakeStreamer plays a container: a few commands, and tar in both
// directions.
type fakeStreamer struct {
	mu       sync.Mutex
	calls    []execRequest
	tarOut   []byte            // what "tar cf" writes
	untarred map[string]string // entries "tar xmf" received
	dirs     map[string]bool   // paths "test -d" accepts
	tarDelay time.Duration     // how long "tar cf" takes to start

	lenientTar bool // "tar xmf" exits 0 even when its input is cut short

	forwarded []string      // port specs of each forward
	die       chan struct{} // closing it fails running forwards
	failFast  bool          // forwards fail before they're ready
}

func (f *fakeStreamer) exec(ctx context.Context, _ *kube.Backend, r execRequest, stdin io.Reader, stdout, stderr io.Writer) error {
	f.mu.Lock()
	f.calls = append(f.calls, r)
	f.mu.Unlock()
	switch r.command[0] {
	case "echo":
		_, _ = fmt.Fprintln(stdout, strings.Join(r.command[1:], " "))
	case "cat":
		_, _ = io.Copy(stdout, stdin)
	case "fail":
		_, _ = fmt.Fprint(stderr, "it broke")
		return utilexec.CodeExitError{Err: errors.New("exit 3"), Code: 3}
	case "sleep":
		<-ctx.Done()
		return ctx.Err()
	case "test":
		if f.dirs[r.command[2]] {
			return nil
		}
		return utilexec.CodeExitError{Err: errors.New("exit 1"), Code: 1}
	case "tar":
		return f.tar(r, stdin, stdout, stderr)
	default:
		return errors.New("stream reset")
	}
	return nil
}

// portForward pretends to listen: LOCAL 0 becomes 40000+i, and the
// forward runs until stopped, or until die closes if set.
func (f *fakeStreamer) portForward(ctx context.Context, _ *kube.Backend, _, pod string, ports []string) (forwarding, error) {
	if pod == "broken" {
		return forwarding{}, errors.New("upgrade refused")
	}
	var fwd []portforward.ForwardedPort
	for i, p := range ports {
		l, r, _ := strings.Cut(p, ":")
		local, _ := strconv.Atoi(l)
		remote, _ := strconv.Atoi(r)
		if local == 0 {
			local = 40000 + i
		}
		fwd = append(fwd, portforward.ForwardedPort{Local: uint16(local), Remote: uint16(remote)})
	}
	ready := make(chan struct{})
	f.mu.Lock()
	f.forwarded = append(f.forwarded, strings.Join(ports, ","))
	die, failFast := f.die, f.failFast
	f.mu.Unlock()
	return forwarding{
		ready: ready,
		ports: func() ([]portforward.ForwardedPort, error) { return fwd, nil },
		run: func() error {
			if failFast {
				return errors.New("pod is not running")
			}
			close(ready)
			select {
			case <-ctx.Done():
				return nil
			case <-die:
				return errors.New("lost connection to pod")
			}
		},
	}, nil
}

func (f *fakeStreamer) tar(r execRequest, stdin io.Reader, stdout, stderr io.Writer) error {
	if r.command[1] == "cf" {
		time.Sleep(f.tarDelay)
		if f.tarOut == nil {
			_, _ = fmt.Fprint(stderr, "tar: no such file")
			return utilexec.CodeExitError{Err: errors.New("exit 2"), Code: 2}
		}
		_, err := stdout.Write(f.tarOut)
		return err
	}
	tr := tar.NewReader(stdin)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			if f.lenientTar {
				return nil // exits 0 on a truncated stream, as a tar might
			}
			return err
		}
		body, _ := io.ReadAll(tr)
		f.mu.Lock()
		f.untarred[r.command[4]+"|"+hdr.Name] = string(body)
		f.mu.Unlock()
	}
}

type tarEntry struct {
	name, body string
	typ        byte
}

func makeTar(t *testing.T, entries ...tarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, e := range entries {
		typ := e.typ
		if typ == 0 {
			typ = tar.TypeReg
		}
		hdr := &tar.Header{Name: e.name, Typeflag: typ, Mode: 0o4755, Size: int64(len(e.body))}
		if typ != tar.TypeReg {
			hdr.Size = 0
		}
		if typ == tar.TypeSymlink {
			hdr.Linkname = "/etc/shadow"
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(e.body)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func newStreamEnv(t *testing.T) (*env, *fakeStreamer) {
	t.Helper()
	e := newEnv(t)
	f := &fakeStreamer{untarred: map[string]string{}, dirs: map[string]bool{"/data": true}}
	e.srv.streams = f
	e.srv.Clusters.All()[0].Config = &rest.Config{}
	return e, f
}

func TestExec(t *testing.T) {
	t.Parallel()
	e, f := newStreamEnv(t)
	e.api.Route("GET json /api/v1/namespaces/default/pods/done", `{"kind":"Pod","apiVersion":"v1","metadata":{"name":"done"},"spec":{"containers":[{"name":"c"}]},"status":{"phase":"Succeeded"}}`)
	runToolCases(t, e, "exec", []toolCase{
		{Name: "stdout", Args: map[string]any{"resource": "web-1", "command": []string{"echo", "hi", "there"}}, Want: []string{"hi there\n--- exit code 0 ---"}, NotWant: []string{"stderr"}},
		{Name: "stdin", Args: map[string]any{"resource": "pod/web-1", "command": []string{"cat"}, "stdin": "piped"}, Want: []string{"piped\n--- exit code 0"}},
		{Name: "exit code and stderr", Args: map[string]any{"resource": "web-1", "command": []string{"fail"}}, WantErr: true, Want: []string{"--- stderr ---\nit broke\n", "--- exit code 3 ---"}},
		{Name: "timeout", Args: map[string]any{"resource": "web-1", "command": []string{"sleep"}, "timeout": "10ms"}, WantErr: true, Want: []string{"still running after 10ms", "may still be running in the container"}, NotWant: []string{"stopped it"}},
		{Name: "stream error", Args: map[string]any{"resource": "web-1", "command": []string{"nc"}}, WantErr: true, Want: []string{"exec in pod/web-1/web: stream reset"}},
		{Name: "workload", Args: map[string]any{"resource": "deploy/web", "command": []string{"echo", "w"}}, Want: []string{"w\n--- exit code 0"}},
		{Name: "container choice", Args: map[string]any{"resource": "multi", "command": []string{"echo"}}, WantErr: true, Want: []string{"several containers"}},
		{Name: "named container", Args: map[string]any{"resource": "multi", "container": "sidecar", "command": []string{"echo", "x"}}, Want: []string{"x\n"}},
		{Name: "completed pod", Args: map[string]any{"resource": "done", "command": []string{"echo"}}, WantErr: true, Want: []string{"has completed (phase Succeeded)"}},
		{Name: "no command", Args: map[string]any{"resource": "web-1", "command": []string{}}, WantErr: true, Want: []string{"command is required"}},
		{Name: "bad timeout", Args: map[string]any{"resource": "web-1", "command": []string{"echo"}, "timeout": "-1s"}, WantErr: true},
		{Name: "no streams", Args: map[string]any{"resource": "web-1", "command": []string{"echo"}, "context": "bare"}, WantErr: true, Want: []string{"no client config"}},
		{Name: "unknown context", Args: map[string]any{"resource": "web-1", "command": []string{"echo"}, "context": "nope"}, WantErr: true},
	})
	t.Cleanup(func() {
		for _, c := range f.calls {
			if c.pod == "multi" && c.container != "sidecar" {
				t.Errorf("exec went to container %q", c.container)
			}
		}
	})
}

func TestExecRealStreamerNeedsConfig(t *testing.T) {
	t.Parallel()
	err := apiStreamer{}.exec(t.Context(), &kube.Backend{}, execRequest{}, nil, io.Discard, io.Discard)
	if !errors.Is(err, errNoStreams) {
		t.Errorf("exec without config = %v", err)
	}
	e := newEnv(t)
	e.srv.Clusters.All()[1].Catalog = kubetest.NewFakeCatalog(kubetest.TestKinds()...)
	got, isErr := e.call(t, "exec", map[string]any{"resource": "web-1", "command": []string{"true"}, "context": "bare"})
	if !isErr || !strings.Contains(got, "no client config") {
		t.Errorf("exec without config = %q", got)
	}
}

func TestCappedBuffer(t *testing.T) {
	t.Parallel()
	c := &cappedBuffer{limit: 4}
	_, _ = c.Write([]byte("abc"))
	_, _ = c.Write([]byte("defg"))
	_, _ = c.Write([]byte("h"))
	if got := c.String(); got != "abcd\n… 4 more bytes not shown\n" {
		t.Errorf("capped = %q", got)
	}
}

func TestCopyDownload(t *testing.T) {
	t.Parallel()
	e, f := newStreamEnv(t)
	f.tarOut = makeTar(t,
		tarEntry{name: "conf/", typ: tar.TypeDir},
		tarEntry{name: "conf/a.txt", body: "alpha"},
		tarEntry{name: "conf/sub/b.txt", body: "beta"},
		tarEntry{name: "conf/link", typ: tar.TypeSymlink},
	)
	dir := t.TempDir()
	got, isErr := e.call(t, "cp", map[string]any{"src": "web-1:/etc/conf", "dst": filepath.Join(dir, "out")})
	if isErr {
		t.Fatalf("download: %s", got)
	}
	kubetest.WantContains(t, got, "copied 2 file(s), 9 bytes", "skipped conf/link")
	if b, _ := os.ReadFile(filepath.Join(dir, "out", "sub", "b.txt")); string(b) != "beta" {
		t.Errorf("b.txt = %q", b)
	}
	if fi, err := os.Stat(filepath.Join(dir, "out", "a.txt")); err != nil || fi.Mode()&os.ModeSetuid != 0 {
		t.Errorf("a.txt mode = %v, %v", fi, err)
	}
	if _, err := os.Lstat(filepath.Join(dir, "out", "link")); err == nil {
		t.Error("symlink was created")
	}
	call := f.calls[len(f.calls)-1]
	if !slices.Equal(call.command, []string{"tar", "cf", "-", "-C", "/etc", "conf"}) {
		t.Errorf("tar command = %v", call.command)
	}

	// An existing directory receives the source inside it.
	got, _ = e.call(t, "cp", map[string]any{"src": "default/web-1:/etc/conf", "dst": dir})
	kubetest.WantContains(t, got, "copied 2 file(s)")
	if _, err := os.Stat(filepath.Join(dir, "conf", "a.txt")); err != nil {
		t.Errorf("copy into existing dir: %v", err)
	}
}

func TestCopyDownloadRejects(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		tar  []byte
		want string
	}{
		{"traversal", makeTar(t, tarEntry{name: "conf/../../evil", body: "x"}), "outside"},
		{"other root", makeTar(t, tarEntry{name: "other/file", body: "x"}), "outside"},
		{"prefix trick", makeTar(t, tarEntry{name: "confx/file", body: "x"}), "outside"},
		{"corrupt", []byte("not a tar archive at all, but long enough to read a header block from it......" + strings.Repeat("x", 512)), "reading tar"},
		{"tar fails", nil, "exited 2: tar: no such file"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e, f := newStreamEnv(t)
			f.tarOut = tc.tar
			dir := t.TempDir()
			got, isErr := e.call(t, "cp", map[string]any{"src": "web-1:/etc/conf", "dst": filepath.Join(dir, "out")})
			if !isErr || !strings.Contains(got, tc.want) {
				t.Errorf("cp = %q, %v; want error containing %q", got, isErr, tc.want)
			}
			if _, err := os.Stat(filepath.Join(filepath.Dir(dir), "evil")); err == nil {
				t.Error("traversal escaped the destination")
			}
		})
	}
	var stats copyStats
	if err := stats.count(maxCopyBytes + 1); !errors.Is(err, errCopyTooLarge) {
		t.Errorf("count over limit = %v", err)
	}
}

func TestCopyUpload(t *testing.T) {
	t.Parallel()
	e, f := newStreamEnv(t)
	src := t.TempDir()
	if err := os.MkdirAll(filepath.Join(src, "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(src, "sub", "x.txt"), []byte("ex"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("/etc/passwd", filepath.Join(src, "link")); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(src, "sub", "x.txt")

	got, isErr := e.call(t, "cp", map[string]any{"src": file, "dst": "web-1:/tmp/y.txt"})
	if isErr {
		t.Fatalf("upload file: %s", got)
	}
	kubetest.WantContains(t, got, "copied 1 file(s), 2 bytes")
	if f.untarred["/tmp|y.txt"] != "ex" {
		t.Errorf("untarred = %v", f.untarred)
	}

	got, _ = e.call(t, "cp", map[string]any{"src": src, "dst": "web-1:/data"})
	kubetest.WantContains(t, got, "skipped "+filepath.Join(src, "link"))
	if f.untarred["/data|"+filepath.Base(src)+"/sub/x.txt"] != "ex" {
		t.Errorf("dir upload into existing dir = %v", f.untarred)
	}

	got, _ = e.call(t, "cp", map[string]any{"src": file, "dst": "web-1:/srv/"})
	kubetest.WantContains(t, got, "copied 1 file(s)")
	if _, ok := f.untarred["/srv|x.txt"]; !ok {
		t.Errorf("trailing-slash upload = %v", f.untarred)
	}
}

// A local read failure truncates the tar stream; a remote tar that exits 0
// on it must not make the upload look successful.
func TestCopyUploadLocalFailure(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads files with mode 0o000")
	}
	for _, lenient := range []bool{true, false} {
		t.Run(fmt.Sprintf("lenient=%t", lenient), func(t *testing.T) {
			t.Parallel()
			e, f := newStreamEnv(t)
			f.lenientTar = lenient
			src := t.TempDir()
			locked := filepath.Join(src, "locked.txt")
			if err := os.WriteFile(locked, []byte("secret"), 0o000); err != nil {
				t.Fatal(err)
			}
			got, isErr := e.call(t, "cp", map[string]any{"src": src, "dst": "web-1:/data"})
			if !isErr || !strings.Contains(got, "permission denied") {
				t.Errorf("upload with unreadable file = %q, %v; want the local error", got, isErr)
			}
		})
	}
}

func TestCopyArgs(t *testing.T) {
	t.Parallel()
	e, _ := newStreamEnv(t)
	runToolCases(t, e, "cp", []toolCase{
		{Name: "both local", Args: map[string]any{"src": "/a", "dst": "/b"}, WantErr: true, Want: []string{"exactly one"}},
		{Name: "both remote", Args: map[string]any{"src": "p:/a", "dst": "q:/b"}, WantErr: true, Want: []string{"exactly one"}},
		{Name: "relative local", Args: map[string]any{"src": "web-1:/a", "dst": "rel/path"}, WantErr: true, Want: []string{"must be absolute"}},
		{Name: "missing local", Args: map[string]any{"src": "/nonexistent/kubemcp-test", "dst": "web-1:/tmp/x"}, WantErr: true, Want: []string{"no such file"}},
		{Name: "special local", Args: map[string]any{"src": "/dev/null", "dst": "web-1:/tmp/x"}, WantErr: true, Want: []string{"not a regular file"}},
		{Name: "missing pod", Args: map[string]any{"src": "gone:/a", "dst": "/tmp/x"}, WantErr: true, Want: []string{"not found"}},
		{Name: "bad timeout", Args: map[string]any{"src": "web-1:/a", "dst": "/tmp/x", "timeout": "x"}, WantErr: true},
	})
	if _, ok := parseRemote("ns/pod:/p"); !ok {
		t.Error("namespaced remote not parsed")
	}
	if _, ok := parseRemote("pod:"); ok {
		t.Error("empty remote path parsed")
	}
}
