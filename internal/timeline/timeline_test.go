package timeline_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/scrothers/kubemcp/internal/timeline"
)

var now = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func ago(d time.Duration) time.Time { return now.Add(-d) }

func mf(manager string, op metav1.ManagedFieldsOperationType, at time.Time, sub, fields string) metav1.ManagedFieldsEntry {
	e := metav1.ManagedFieldsEntry{Manager: manager, Operation: op, Time: &metav1.Time{Time: at}, Subresource: sub}
	if fields != "" {
		e.FieldsV1 = metav1.NewFieldsV1(fields)
	}
	return e
}

func TestFieldPaths(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		kind  string
		depth int
		raw   string
		want  []string
	}{
		{
			name: "replicas",
			raw:  `{"f:spec":{"f:replicas":{}}}`,
			want: []string{"spec.replicas"},
		},
		{
			name: "image by container name through the pod template",
			raw:  `{"f:spec":{"f:template":{"f:spec":{"f:containers":{"k:{\"name\":\"app\"}":{".":{},"f:image":{}}}}}}}`,
			want: []string{"spec.template.spec.containers[app].image"},
		},
		{
			name: "deeper paths collapse",
			raw:  `{"f:metadata":{"f:labels":{"f:a":{},"f:b":{}}},"f:spec":{"f:template":{"f:metadata":{"f:labels":{"f:app":{}}}}}}`,
			want: []string{"metadata.labels.a", "metadata.labels.b", "spec.template.metadata.labels"},
		},
		{
			name:  "depth one",
			depth: 1,
			raw:   `{"f:spec":{"f:replicas":{},"f:selector":{}},"f:metadata":{"f:labels":{}}}`,
			want:  []string{"metadata", "spec"},
		},
		{
			name: "multi-field list keys",
			raw:  `{"f:spec":{"f:ports":{"k:{\"port\":80,\"protocol\":\"TCP\"}":{".":{},"f:targetPort":{}}}}}`,
			want: []string{"spec.ports[port=80,protocol=TCP].targetPort"},
		},
		{
			name: "set values and indexes",
			raw:  `{"f:metadata":{"f:finalizers":{"v:\"kubernetes.io/pvc-protection\"":{}}},"f:spec":{"f:items":{"i:0":{}}}}`,
			want: []string{"metadata.finalizers[kubernetes.io/pvc-protection]", "spec.items[0]"},
		},
		{
			name: "owned marker alone is the path",
			raw:  `{"f:spec":{".":{}}}`,
			want: []string{"spec"},
		},
		{
			name: "configmap data names keys only",
			kind: "ConfigMap",
			raw:  `{"f:data":{".":{},"f:app.properties":{},"f:log.level":{}},"f:metadata":{"f:labels":{"f:x":{}}}}`,
			want: []string{"data.app.properties", "data.log.level", "metadata.labels.x"},
		},
		{
			name:  "secret data keys survive a shallow depth",
			kind:  "Secret",
			depth: 1,
			raw:   `{"f:data":{"f:password":{}},"f:stringData":{"f:token":{}},"f:type":{}}`,
			want:  []string{"data.password", "stringData.token", "type"},
		},
		{
			name: "secret list keys and set values are hidden",
			kind: "Secret",
			raw:  `{"f:metadata":{"f:finalizers":{"v:\"hunter2\"":{}},"f:ownerReferences":{"k:{\"uid\":\"s3cr3t\"}":{".":{},"f:name":{}}}}}`,
			want: []string{"metadata.finalizers[…]", "metadata.ownerReferences[…].name"},
		},
		{
			name: "control characters and long names are cleaned",
			raw:  `{"f:a\nb\u001b[31m":{},"f:` + strings.Repeat("x", 100) + `":{}}`,
			want: []string{"a b [31m", strings.Repeat("x", 64) + "…"},
		},
		{
			name: "unknown selector kinds are skipped",
			raw:  `{"z:odd":{},"f:ok":{}}`,
			want: []string{"ok"},
		},
		{
			name: "bad list key",
			raw:  `{"f:l":{"k:{bad":{"f:x":{}}}}`,
			want: []string{"l[?].x"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := timeline.FieldPaths([]byte(tt.raw), tt.kind, tt.depth)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(got, tt.want) {
				t.Errorf("FieldPaths = %q, want %q", got, tt.want)
			}
		})
	}
	if _, err := timeline.FieldPaths([]byte("{"), "", 0); err == nil {
		t.Error("FieldPaths accepted invalid JSON")
	}
}

func TestObjectEntries(t *testing.T) {
	t.Parallel()
	opt := timeline.Options{Since: ago(time.Hour)}
	old := metav1.Time{Time: ago(48 * time.Hour)}
	tests := []struct {
		name    string
		kind    string
		meta    metav1.ObjectMeta
		opt     timeline.Options
		want    []string // "AGE-offset|change|by"
		wantNot []string
	}{
		{
			name: "edit in the window",
			kind: "Deployment",
			meta: metav1.ObjectMeta{CreationTimestamp: old, ManagedFields: []metav1.ManagedFieldsEntry{
				mf("kubectl-edit", metav1.ManagedFieldsOperationUpdate, ago(10*time.Minute), "", `{"f:spec":{"f:replicas":{}}}`),
				mf("kubectl", metav1.ManagedFieldsOperationApply, ago(5*time.Hour), "", `{"f:spec":{"f:paused":{}}}`),
			}},
			opt:     opt,
			want:    []string{"updated spec.replicas|kubectl-edit"},
			wantNot: []string{"spec.paused"},
		},
		{
			name: "status hidden by default",
			kind: "Deployment",
			meta: metav1.ObjectMeta{CreationTimestamp: old, ManagedFields: []metav1.ManagedFieldsEntry{
				mf("kube-controller-manager", metav1.ManagedFieldsOperationUpdate, ago(time.Minute), "status", `{"f:status":{"f:replicas":{}}}`),
				mf("legacy", metav1.ManagedFieldsOperationUpdate, ago(time.Minute), "", `{"f:status":{"f:replicas":{}}}`),
			}},
			opt:     opt,
			wantNot: []string{"status"},
		},
		{
			name: "status shown on request, with its subresource",
			kind: "Deployment",
			meta: metav1.ObjectMeta{CreationTimestamp: old, ManagedFields: []metav1.ManagedFieldsEntry{
				mf("kube-controller-manager", metav1.ManagedFieldsOperationUpdate, ago(time.Minute), "status", `{"f:status":{"f:replicas":{}}}`),
			}},
			opt:  timeline.Options{Since: ago(time.Hour), IncludeStatus: true},
			want: []string{"updated status.replicas|kube-controller-manager (status)"},
		},
		{
			name: "creation absorbs the first apply",
			kind: "ConfigMap",
			meta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: ago(30 * time.Minute)}, ManagedFields: []metav1.ManagedFieldsEntry{
				mf("kubectl-client-side-apply", metav1.ManagedFieldsOperationUpdate, ago(30*time.Minute).Add(time.Second), "", `{"f:data":{"f:a":{}}}`),
			}},
			opt:     opt,
			want:    []string{"created|kubectl-client-side-apply"},
			wantNot: []string{"updated"},
		},
		{
			name: "created without managers",
			kind: "ConfigMap",
			meta: metav1.ObjectMeta{CreationTimestamp: metav1.Time{Time: ago(time.Minute)}},
			opt:  opt,
			want: []string{"created|-"},
		},
		{
			name: "deletion with finalizers",
			kind: "PersistentVolumeClaim",
			meta: metav1.ObjectMeta{CreationTimestamp: old, DeletionTimestamp: &metav1.Time{Time: ago(time.Minute)}, Finalizers: []string{"kubernetes.io/pvc-protection"}},
			opt:  opt,
			want: []string{"deletion requested (waiting on finalizers: kubernetes.io/pvc-protection)|-"},
		},
		{
			name: "configmap key edit names keys only",
			kind: "ConfigMap",
			meta: metav1.ObjectMeta{CreationTimestamp: old, ManagedFields: []metav1.ManagedFieldsEntry{
				mf("kubectl-edit", metav1.ManagedFieldsOperationUpdate, ago(time.Minute), "", `{"f:data":{"f:log.level":{}}}`),
			}},
			opt:  opt,
			want: []string{"updated data.log.level|kubectl-edit"},
		},
		{
			name: "many paths are capped, odd operations and empty fields handled",
			kind: "Deployment",
			meta: metav1.ObjectMeta{CreationTimestamp: old, ManagedFields: []metav1.ManagedFieldsEntry{
				mf("m", "Custom", ago(time.Minute), "", `{"f:a":{},"f:b":{},"f:c":{},"f:d":{},"f:e":{},"f:f":{},"f:g":{},"f:h":{}}`),
				mf("empty", metav1.ManagedFieldsOperationUpdate, ago(time.Minute), "", `{}`),
				mf("broken", "", ago(time.Minute), "", `{`),
				mf("nofields", metav1.ManagedFieldsOperationUpdate, ago(time.Minute), "", ""),
			}},
			opt:  opt,
			want: []string{"custom a, b, c, d, e, f (+2 more)|m", "changed (unreadable fields)|broken"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := tt.meta
			entries := timeline.ObjectEntries(tt.kind, "x/y", &m, tt.opt)
			var got []string
			for _, e := range entries {
				got = append(got, e.Change+"|"+e.By)
			}
			joined := strings.Join(got, "\n")
			for _, w := range tt.want {
				if !strings.Contains(joined, w) {
					t.Errorf("entries missing %q:\n%s", w, joined)
				}
			}
			for _, w := range tt.wantNot {
				if strings.Contains(joined, w) {
					t.Errorf("entries have %q:\n%s", w, joined)
				}
			}
		})
	}
}

func TestOwnedAt(t *testing.T) {
	t.Parallel()
	m := &metav1.ObjectMeta{ManagedFields: []metav1.ManagedFieldsEntry{
		mf("a", metav1.ManagedFieldsOperationUpdate, ago(2*time.Hour), "", `{"f:metadata":{"f:annotations":{"f:rev":{}}}}`),
		mf("b", metav1.ManagedFieldsOperationUpdate, ago(time.Hour), "", `{"f:metadata":{"f:annotations":{"f:rev":{}}}}`),
		mf("c", metav1.ManagedFieldsOperationUpdate, ago(time.Minute), "status", `{"f:metadata":{"f:annotations":{"f:rev":{}}}}`),
		mf("d", metav1.ManagedFieldsOperationUpdate, ago(time.Minute), "", `{"f:spec":{}}`),
		mf("e", metav1.ManagedFieldsOperationUpdate, ago(time.Minute), "", `{`),
		{Manager: "no-time", FieldsV1: metav1.NewFieldsV1(`{}`)},
	}}
	at, ok := timeline.OwnedAt(m, "metadata", "annotations", "rev")
	if !ok || !at.Equal(ago(time.Hour)) {
		t.Errorf("OwnedAt = %v, %v; want %v", at, ok, ago(time.Hour))
	}
	if _, ok := timeline.OwnedAt(m, "spec", "replicas"); ok {
		t.Error("OwnedAt found a path nobody owns")
	}
}

func TestKeepEvent(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		typ, reason string
		want        bool
	}{
		{"Warning", "BackOff", true},
		{"Normal", "ScalingReplicaSet", true},
		{"Normal", "Killing", true},
		{"Normal", "Pulled", false},
	} {
		if got := timeline.KeepEvent(tt.typ, tt.reason); got != tt.want {
			t.Errorf("KeepEvent(%s, %s) = %v", tt.typ, tt.reason, got)
		}
	}
}

func TestCapLines(t *testing.T) {
	t.Parallel()
	in := "a\nb\nc\nd\n"
	if got := timeline.CapLines(in, 4); got != in {
		t.Errorf("CapLines kept-all = %q", got)
	}
	if got, want := timeline.CapLines(in, 2), "a\nb\n… 2 more lines\n"; got != want {
		t.Errorf("CapLines = %q, want %q", got, want)
	}
}

func TestMergeAndRender(t *testing.T) {
	t.Parallel()
	a := timeline.Entry{Time: ago(10 * time.Minute), Object: "deployment/web", Change: "updated spec.replicas", By: "kubectl"}
	b := timeline.Entry{Time: ago(5 * time.Minute), Object: "pod/web-1", Change: "Warning BackOff:\nrestarting\x1b[31m failed", By: ""}
	c := timeline.Entry{Time: ago(time.Minute), Object: "deployment/web", Change: "revision 1 → 2", By: "-", Detail: "--- r1\n+++ r2\n-a\x1b[0m\n+b\n"}
	merged := timeline.Merge([]timeline.Entry{c, a}, []timeline.Entry{b, a})
	if len(merged) != 3 || merged[0] != a || merged[2].Object != "deployment/web" {
		t.Fatalf("Merge = %+v", merged)
	}

	r := timeline.Render(merged, now, 0)
	if r.Shown != 3 || r.Total != 3 {
		t.Errorf("Shown, Total = %d, %d", r.Shown, r.Total)
	}
	lines := strings.Split(strings.TrimSuffix(r.Table, "\n"), "\n")
	if len(lines) != 4 || !strings.HasPrefix(lines[0], "AGE") || !strings.Contains(lines[0], "OBJECT") || strings.Fields(lines[0])[2] != "BY" || strings.Fields(lines[0])[3] != "CHANGE" || strings.HasSuffix(lines[1], " ") {
		t.Fatalf("table = %q", r.Table)
	}
	if !strings.HasPrefix(lines[1], "10m") || !strings.Contains(lines[1], "updated spec.replicas") {
		t.Errorf("first row = %q", lines[1])
	}
	if !strings.Contains(lines[2], "Warning BackOff: restarting [31m failed") || strings.ContainsAny(r.Table, "\x1b") {
		t.Errorf("event row = %q", lines[2])
	}
	if !strings.Contains(lines[3], "(details [1])") {
		t.Errorf("detail row = %q", lines[3])
	}
	wantDetails := "Details:\n[1] deployment/web: revision 1 → 2\n    --- r1\n    +++ r2\n    -a [0m\n    +b\n"
	if r.Details != wantDetails {
		t.Errorf("Details = %q, want %q", r.Details, wantDetails)
	}
}

func TestRenderLimit(t *testing.T) {
	t.Parallel()
	a := timeline.Entry{Time: ago(10 * time.Minute), Object: "deployment/web", Change: "updated spec.replicas", By: "kubectl"}
	c := timeline.Entry{Time: ago(time.Minute), Object: "deployment/web", Change: "revision 1 → 2", By: "-"}
	merged := []timeline.Entry{a, a, c}
	limited := timeline.Render(merged, now, 1)
	if limited.Shown != 1 || limited.Total != 3 || !strings.Contains(limited.Table, "revision 1") || strings.Contains(limited.Table, "spec.replicas") {
		t.Errorf("limited = %+v", limited)
	}
	if future := timeline.Render([]timeline.Entry{{Time: now.Add(time.Hour), Object: "x/y", Change: "z"}}, now, 0); !strings.Contains(future.Table, "0s") {
		t.Errorf("future entry age: %q", future.Table)
	}
}
