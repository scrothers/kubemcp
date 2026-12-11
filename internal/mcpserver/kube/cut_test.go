package kube_test

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
	"unicode/utf8"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube/kubetest"
)

func lines(n int) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "line %06d\n", i)
	}
	return b.String()
}

func TestCut(t *testing.T) {
	t.Parallel()
	if got := kube.Cut("body\n", "trailer\n", "hint"); got != "body\ntrailer\n" {
		t.Errorf("small = %q", got)
	}
	body := lines(40000) // ~480 KiB
	got := kube.Cut(body, "\nMore results: continue=tok\n", "narrow it")
	if len(got) > kube.MaxOutputBytes {
		t.Errorf("len = %d", len(got))
	}
	if !strings.HasPrefix(got, "line 000000\n") || !strings.HasSuffix(got, "\nMore results: continue=tok\n") || !strings.Contains(got, "\n… output truncated at 262144 bytes; narrow it.\n") {
		t.Errorf("cut = …%q", got[len(got)-200:])
	}
	// The cut lands on a line boundary.
	before, _, _ := strings.Cut(got, "\n… output truncated")
	if last := before[strings.LastIndexByte(before, '\n')+1:]; len(last) != len("line 000000") {
		t.Errorf("not at a line boundary: %q", last)
	}
	if got := kube.Truncate(strings.Repeat("é", kube.MaxOutputBytes)); !strings.Contains(got, kube.DefaultHint) {
		t.Errorf("Truncate note missing")
	}
}

func TestCutTail(t *testing.T) {
	t.Parallel()
	if got := kube.CutTail("a\nb\n", "h"); got != "a\nb\n" {
		t.Errorf("small = %q", got)
	}
	got := kube.CutTail(lines(40000), "narrow it")
	if len(got) > kube.MaxOutputBytes || !strings.HasPrefix(got, "… earlier output dropped") || !strings.HasSuffix(got, "line 039999\n") {
		t.Errorf("tail = %q…%q", got[:80], got[len(got)-20:])
	}
	_, rest, _ := strings.Cut(got, "narrow it.\n")
	if !strings.HasPrefix(rest, "line ") {
		t.Errorf("not at a line start: %q", rest[:20])
	}
}

func TestReadTail(t *testing.T) {
	t.Parallel()
	got, cut, err := kube.ReadTail(iotest.OneByteReader(strings.NewReader(lines(10))), 1000)
	if err != nil || cut || string(got) != lines(10) {
		t.Errorf("short = %q, %v, %v", got, cut, err)
	}
	got, cut, err = kube.ReadTail(strings.NewReader(lines(100000)), 100)
	if err != nil || !cut || !strings.HasSuffix(string(got), "line 099999\n") || !strings.HasPrefix(string(got), "line ") || len(got) > 100 {
		t.Errorf("long = %q, %v, %v", got, cut, err)
	}
	if _, _, err := kube.ReadTail(iotest.ErrReader(io.ErrUnexpectedEOF), 10); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("err = %v", err)
	}
}

func TestListAll(t *testing.T) {
	t.Parallel()
	api := kubetest.NewFakeAPI(t)
	pages := 0
	api.Handle("GET json /api/v1/namespaces/default/configmaps", func(w http.ResponseWriter, r *http.Request) {
		pages++
		next := r.URL.Query().Get("continue") + "x"
		if len(next) > 3 {
			next = ""
		}
		fmt.Fprintf(w, `{"kind":"ConfigMapList","apiVersion":"v1","metadata":{"continue":%q},"items":[{"metadata":{"name":"c%d"}},{"metadata":{"name":"d%d"}}]}`, next, pages, pages)
	})
	b, _ := kubetest.Clusters(t, api).Lookup("")
	ri := b.Dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("default")
	items, more, err := kube.ListAll(t.Context(), ri, metav1.ListOptions{}, 100)
	if err != nil || more || len(items) != 8 {
		t.Errorf("all = %d items, more %v, %v", len(items), more, err)
	}
	items, more, err = kube.ListAll(t.Context(), ri, metav1.ListOptions{}, 3)
	if err != nil || !more || len(items) != 4 {
		t.Errorf("capped = %d items, more %v, %v", len(items), more, err)
	}
	if _, _, err := kube.ListAll(t.Context(), ri, metav1.ListOptions{Continue: "boom"}, 3); err == nil {
		t.Error("no error from a failing page")
	}
}

func TestSelectCapsMatches(t *testing.T) {
	t.Parallel()
	api := kubetest.NewFakeAPI(t)
	items := make([]string, kube.Page)
	for i := range items {
		items[i] = fmt.Sprintf(`{"metadata":{"name":"p%d","namespace":"default"}}`, i)
	}
	api.Route("GET json /api/v1/namespaces/default/pods", `{"kind":"PodList","apiVersion":"v1","metadata":{"continue":"again"},"items":[`+strings.Join(items, ",")+`]}`)
	c := kubetest.Clusters(t, api)
	b, targets, err := c.ResolveTargets(t.Context(), "", "pods")
	if err != nil {
		t.Fatal(err)
	}
	_, err = kube.Select(t.Context(), b, targets, kube.Selection{Verb: "delete", All: true})
	if !errors.Is(err, kube.ErrArgs) || !strings.Contains(err.Error(), "more than 1000 pods match") {
		t.Errorf("err = %v", err)
	}
}

func TestReadTailKeepsPartialOnError(t *testing.T) {
	t.Parallel()
	r := io.MultiReader(strings.NewReader("one\ntwo\nthree\n"), iotest.ErrReader(io.ErrUnexpectedEOF))
	got, cut, err := kube.ReadTail(r, 8)
	if !errors.Is(err, io.ErrUnexpectedEOF) || !cut || string(got) != "three\n" {
		t.Errorf("ReadTail = %q, %v, %v", got, cut, err)
	}
}

func TestReadTailStartsOnRune(t *testing.T) {
	t.Parallel()
	got, cut, err := kube.ReadTail(strings.NewReader(strings.Repeat("é", 50)), 21)
	if err != nil || !cut || !utf8.Valid(got) || len(got) == 0 {
		t.Errorf("ReadTail = %q, %v, %v", got, cut, err)
	}
}

func TestListAllClampsLimit(t *testing.T) {
	t.Parallel()
	api := kubetest.NewFakeAPI(t)
	var gotLimit string
	api.Handle("GET json /api/v1/namespaces/default/configmaps", func(w http.ResponseWriter, r *http.Request) {
		gotLimit = r.URL.Query().Get("limit")
		fmt.Fprint(w, `{"kind":"ConfigMapList","apiVersion":"v1","metadata":{"continue":"more"},"items":[{"metadata":{"name":"c"}}]}`)
	})
	b, _ := kubetest.Clusters(t, api).Lookup("")
	ri := b.Dynamic.Resource(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}).Namespace("default")
	items, more, err := kube.ListAll(t.Context(), ri, metav1.ListOptions{}, 0)
	if err != nil || !more || len(items) != 1 || gotLimit != "1" {
		t.Errorf("ListAll = %d items, more %v, limit %q, %v", len(items), more, gotLimit, err)
	}
}
