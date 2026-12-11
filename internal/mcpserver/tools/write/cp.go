package write

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	utilexec "k8s.io/client-go/util/exec"
)

const (
	defaultCopyTimeout = 2 * time.Minute
	maxCopyTimeout     = 10 * time.Minute
	maxCopyBytes       = 512 << 20
)

const cpDescription = "Like `kubectl cp`: copy files or directories between a container and this machine, using " +
	"tar in the container (it must have tar). One side is `[NAMESPACE/]POD:PATH`, the other an absolute local " +
	"path. An existing local or remote directory receives the source inside it. Symlinks are skipped; at most " +
	"512 MiB."

// errCopyTooLarge stops a copy past maxCopyBytes.
var errCopyTooLarge = fmt.Errorf("copy exceeds %d MiB", maxCopyBytes>>20)

type cpInput struct {
	Context   string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Src       string `json:"src" jsonschema:"source: [NAMESPACE/]POD:PATH or an absolute local path"`
	Dst       string `json:"dst" jsonschema:"destination: [NAMESPACE/]POD:PATH or an absolute local path"`
	Namespace string `json:"namespace,omitempty" jsonschema:"-n: namespace when the pod spec names none"`
	Container string `json:"container,omitempty" jsonschema:"-c: container name"`
	Timeout   string `json:"timeout,omitempty" jsonschema:"give up after this long (default 2m, at most 10m)"`
}

// remoteSpec is the container side of a copy.
type remoteSpec struct{ namespace, pod, path string }

// parseRemote reads [NAMESPACE/]POD:PATH; ok is false for local paths.
func parseRemote(s string) (remoteSpec, bool) {
	if filepath.IsAbs(s) {
		return remoteSpec{}, false
	}
	target, p, found := strings.Cut(s, ":")
	if !found || target == "" || p == "" {
		return remoteSpec{}, false
	}
	ns, pod, hasNS := strings.Cut(target, "/")
	if !hasNS {
		ns, pod = "", target
	}
	return remoteSpec{namespace: ns, pod: pod, path: p}, true
}

// copyStats tallies a copy and what it skipped.
type copyStats struct {
	files   int64
	bytes   atomic.Int64 // read by progress reports while copying
	skipped []string
}

func (c *copyStats) count(n int64) error {
	if c.bytes.Add(n) > maxCopyBytes {
		return errCopyTooLarge
	}
	return nil
}

func (s *Tools) cp(ctx context.Context, req *mcp.CallToolRequest, in cpInput) (*mcp.CallToolResult, any, error) {
	src, srcRemote := parseRemote(in.Src)
	dst, dstRemote := parseRemote(in.Dst)
	switch {
	case srcRemote == dstRemote:
		return nil, nil, fmt.Errorf("%w: exactly one of src and dst must be POD:PATH, the other an absolute local path", kube.ErrArgs)
	case !srcRemote && !filepath.IsAbs(in.Src), !dstRemote && !filepath.IsAbs(in.Dst):
		return nil, nil, fmt.Errorf("%w: local paths must be absolute", kube.ErrArgs)
	}
	timeout, err := boundedDuration(in.Timeout, defaultCopyTimeout, maxCopyTimeout)
	if err != nil {
		return nil, nil, err
	}
	remote := src
	if dstRemote {
		remote = dst
	}
	if remote.namespace == "" {
		remote.namespace = in.Namespace
	}
	b, target, _, err := s.containerTarget(ctx, in.Context, remote.namespace, "pod/"+remote.pod, in.Container)
	if err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var stats copyStats
	prog := tools.NewProgress(req, timeout)
	stop := prog.Heartbeat(ctx, s.Poll, func() string {
		return fmt.Sprintf("copied %d bytes from %s to %s", stats.bytes.Load(), in.Src, in.Dst)
	})
	if srcRemote {
		err = s.download(ctx, b, target, src.path, filepath.Clean(in.Dst), &stats)
	} else {
		err = s.upload(ctx, b, target, filepath.Clean(in.Src), dst.path, &stats)
	}
	stop()
	if err != nil {
		return nil, nil, err
	}
	var out strings.Builder
	for _, sk := range stats.skipped {
		out.WriteString("skipped " + sk + "\n")
	}
	fmt.Fprintf(&out, "copied %d file(s), %d bytes, from %s to %s\n", stats.files, stats.bytes.Load(), in.Src, in.Dst)
	return tools.Text(out.String()), nil, nil
}

// runTar execs tar in the container, wiring stdin or stdout to the caller
// and turning a non-zero exit into an error carrying tar's stderr.
func (s *Tools) runTar(ctx context.Context, b *kube.Backend, target execRequest, args []string, stdin io.Reader, stdout io.Writer) error {
	target.command = append([]string{"tar"}, args...)
	stderr := &cappedBuffer{limit: 4 << 10}
	err := s.streams.exec(ctx, b, target, stdin, stdout, stderr)
	var exitErr utilexec.ExitError
	if errors.As(err, &exitErr) {
		return fmt.Errorf("tar in pod/%s exited %d: %s", target.pod, exitErr.ExitStatus(), strings.TrimSpace(stderr.String()))
	}
	if err != nil {
		return fmt.Errorf("tar in pod/%s: %w", target.pod, err)
	}
	return nil
}

// download copies remotePath out of the container to local.
func (s *Tools) download(ctx context.Context, b *kube.Backend, target execRequest, remotePath, local string, stats *copyStats) error {
	remotePath = path.Clean(remotePath)
	base := path.Base(remotePath)
	if fi, err := os.Stat(local); err == nil && fi.IsDir() {
		local = filepath.Join(local, base)
	}
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := s.runTar(ctx, b, target, []string{"cf", "-", "-C", path.Dir(remotePath), base}, nil, pw)
		_ = pw.CloseWithError(err)
		done <- err
	}()
	extractErr := extract(tar.NewReader(pr), base, local, stats)
	_ = pr.CloseWithError(cmpErr(extractErr, io.ErrClosedPipe))
	tarErr := <-done
	if extractErr != nil && !errors.Is(extractErr, tarErr) {
		return extractErr
	}
	return tarErr
}

func cmpErr(err, fallback error) error {
	if err != nil {
		return err
	}
	return fallback
}

// extract writes a tar stream of base (a file or directory) to local,
// refusing entries that would land outside it and skipping links and
// special files.
func extract(tr *tar.Reader, base, local string, stats *copyStats) error {
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("reading tar from container: %w", err)
		}
		name := path.Clean(hdr.Name)
		rel, ok := strings.CutPrefix(name, base)
		if !ok || (rel != "" && !strings.HasPrefix(rel, "/")) {
			return fmt.Errorf("refusing tar entry %q outside %q", hdr.Name, base)
		}
		target := filepath.Join(local, filepath.FromSlash(rel))
		if r, err := filepath.Rel(local, target); err != nil || r == ".." || strings.HasPrefix(r, ".."+string(filepath.Separator)) {
			return fmt.Errorf("refusing tar entry %q outside the destination", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o750); err != nil {
				return err
			}
		case tar.TypeReg:
			if err := writeFile(tr, target, hdr, stats); err != nil {
				return err
			}
		default:
			stats.skipped = append(stats.skipped, fmt.Sprintf("%s (not a regular file or directory)", hdr.Name))
		}
	}
}

func writeFile(r io.Reader, target string, hdr *tar.Header, stats *copyStats) error {
	if err := stats.count(hdr.Size); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(target), 0o750); err != nil {
		return err
	}
	// Drop setuid/setgid/sticky; keep at least owner read-write.
	mode := hdr.FileInfo().Mode().Perm() | 0o600
	f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode) //nolint:gosec // the destination is the caller's to choose; entries are confined to it
	if err != nil {
		return err
	}
	if _, err := io.CopyN(f, r, hdr.Size); err != nil {
		_ = f.Close()
		return fmt.Errorf("writing %s: %w", target, err)
	}
	stats.files++
	return f.Close()
}

// upload copies local into the container at remotePath.
func (s *Tools) upload(ctx context.Context, b *kube.Backend, target execRequest, local, remotePath string, stats *copyStats) error {
	fi, err := os.Lstat(local)
	if err != nil {
		return err
	}
	if !fi.IsDir() && !fi.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file or directory", local)
	}
	// An existing remote directory receives the source inside it.
	dir, name := path.Dir(path.Clean(remotePath)), path.Base(path.Clean(remotePath))
	if strings.HasSuffix(remotePath, "/") || s.remoteIsDir(ctx, b, target, remotePath) {
		dir, name = path.Clean(remotePath), filepath.Base(local)
	}
	pr, pw := io.Pipe()
	writeErr := make(chan error, 1)
	go func() {
		err := writeTar(pw, local, name, stats)
		_ = pw.CloseWithError(err)
		writeErr <- err
	}()
	err = s.runTar(ctx, b, target, []string{"xmf", "-", "-C", dir}, pr, io.Discard)
	_ = pr.CloseWithError(cmpErr(err, io.ErrClosedPipe))
	// A local failure truncates the stream; the remote tar may still exit 0
	// on what it got, which is not a successful upload.
	if werr := <-writeErr; werr != nil && (err == nil || !errors.Is(werr, err) && !errors.Is(werr, io.ErrClosedPipe)) {
		return werr
	}
	return err
}

func (s *Tools) remoteIsDir(ctx context.Context, b *kube.Backend, target execRequest, p string) bool {
	target.command = []string{"test", "-d", p}
	return s.streams.exec(ctx, b, target, nil, io.Discard, io.Discard) == nil
}

// writeTar streams local (file or directory) as a tar whose entries are
// rooted at name.
func writeTar(w io.Writer, local, name string, stats *copyStats) error {
	tw := tar.NewWriter(w)
	err := filepath.WalkDir(local, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(local, p)
		if err != nil {
			return err
		}
		entry := path.Join(name, filepath.ToSlash(rel))
		info, err := d.Info()
		if err != nil {
			return err
		}
		if !d.IsDir() && !info.Mode().IsRegular() {
			stats.skipped = append(stats.skipped, p+" (not a regular file or directory)")
			return nil
		}
		hdr, err := tar.FileInfoHeader(info, "")
		if err != nil {
			return err
		}
		hdr.Name = entry
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		if err := stats.count(info.Size()); err != nil {
			return err
		}
		f, err := os.Open(p) //nolint:gosec // walking the caller's chosen source
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		if _, err := io.Copy(tw, f); err != nil {
			return err
		}
		stats.files++
		return nil
	})
	if err != nil {
		return err
	}
	return tw.Close()
}
