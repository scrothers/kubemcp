package health

import (
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

var now = time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)

func parse(t *testing.T, s string) *unstructured.Unstructured {
	t.Helper()
	u := &unstructured.Unstructured{}
	if err := u.UnmarshalJSON([]byte(s)); err != nil {
		t.Fatalf("bad fixture: %v\n%s", err, s)
	}
	return u
}

func events(t *testing.T, specs ...string) []unstructured.Unstructured {
	t.Helper()
	out := make([]unstructured.Unstructured, 0, len(specs))
	for _, s := range specs {
		out = append(out, *parse(t, `{"kind":"Event",`+strings.TrimPrefix(s, "{")))
	}
	return out
}

// text flattens findings to "severity ref summary | evidence; ..." lines.
func text(fs []Finding) string {
	var b strings.Builder
	for _, f := range fs {
		b.WriteString(f.Severity.String() + " " + f.Ref + " " + f.Summary + " | " + strings.Join(f.Evidence, "; ") + "\n")
	}
	return b.String()
}

func TestCheck(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		obj    string
		events []string
		want   []string // substrings of the flattened findings
		none   []string // substrings that must be absent
		logs   *LogWant
	}{
		{
			name: "crash loop with oom",
			obj: `{"kind":"Pod","metadata":{"name":"web-1"},"spec":{"containers":[{"name":"app","resources":{"limits":{"memory":"16Mi"}}}]},
				"status":{"phase":"Running","containerStatuses":[{"name":"app","restartCount":5,"ready":false,
				"state":{"waiting":{"reason":"CrashLoopBackOff"}},
				"lastState":{"terminated":{"reason":"OOMKilled","exitCode":137,"finishedAt":"2026-12-11T11:55:00Z"}}}]}}`,
			want: []string{"blocker Pod/web-1 container app keeps terminating with OOMKilled (exit code 137) (5 restarts)", "memory limit 16Mi", "last terminated 5m ago"},
			none: []string{"not ready"},
			logs: &LogWant{Pod: "web-1", Container: "app", Previous: true},
		},
		{
			name: "oom without a limit",
			obj: `{"kind":"Pod","metadata":{"name":"p"},"status":{"containerStatuses":[{"name":"app","restartCount":2,
				"state":{"waiting":{"reason":"CrashLoopBackOff"}},"lastState":{"terminated":{"exitCode":137,"message":"killed\nby kernel"}}}]}}`,
			want: []string{"no memory limit is set", "killed by kernel"},
		},
		{
			name: "crash loop without history",
			obj:  `{"kind":"Pod","metadata":{"name":"p"},"status":{"containerStatuses":[{"name":"app","state":{"waiting":{"reason":"CrashLoopBackOff"}}}]}}`,
			want: []string{"container app is crash-looping (0 restarts)"},
		},
		{
			name: "image pull",
			obj: `{"kind":"Pod","metadata":{"name":"p"},"status":{"containerStatuses":[{"name":"app","image":"nginx:nope",
				"state":{"waiting":{"reason":"ImagePullBackOff","message":"Back-off pulling image"}}}]}}`,
			want: []string{"container app can't start (ImagePullBackOff)", "image nginx:nope", "Back-off pulling image"},
		},
		{
			name: "config error",
			obj: `{"kind":"Pod","metadata":{"name":"p"},"status":{"containerStatuses":[{"name":"app",
				"state":{"waiting":{"reason":"CreateContainerConfigError","message":"configmap \"cfg\" not found"}}}]}}`,
			want: []string{"CreateContainerConfigError", `configmap "cfg" not found`},
		},
		{
			name: "container creating is not a problem",
			obj:  `{"kind":"Pod","metadata":{"name":"p"},"status":{"phase":"Pending","containerStatuses":[{"name":"app","state":{"waiting":{"reason":"ContainerCreating"}}}]}}`,
			none: []string{"app"},
		},
		{
			name:   "pending and unschedulable",
			obj:    `{"kind":"Pod","metadata":{"name":"p"},"status":{"phase":"Pending","conditions":[{"type":"PodScheduled","status":"False","reason":"Unschedulable","message":"0/3 nodes are available: insufficient cpu."}]}}`,
			events: []string{`{"type":"Warning","reason":"FailedScheduling","message":"0/3 nodes are available","count":4,"lastTimestamp":"2026-12-11T11:59:00Z"}`},
			want:   []string{"blocker Pod/p pod can't be scheduled (Unschedulable) | 0/3 nodes are available: insufficient cpu."},
			none:   []string{"FailedScheduling"},
		},
		{
			name: "failed pod",
			obj:  `{"kind":"Pod","metadata":{"name":"p"},"status":{"phase":"Failed","reason":"Evicted","message":"node pressure"}}`,
			want: []string{"degraded Pod/p pod failed: Evicted | node pressure"},
		},
		{
			name: "init container failed",
			obj:  `{"kind":"Pod","metadata":{"name":"p"},"status":{"initContainerStatuses":[{"name":"mig","state":{"terminated":{"reason":"Error","exitCode":1}}}]}}`,
			want: []string{"blocker Pod/p init container mig exited with Error (exit code 1)"},
			logs: &LogWant{Pod: "p", Container: "mig"},
		},
		{
			name: "container OOMKilled between restarts",
			obj:  `{"kind":"Pod","metadata":{"name":"p"},"status":{"containerStatuses":[{"name":"app","restartCount":1,"state":{"terminated":{"reason":"OOMKilled","exitCode":137}}}]}}`,
			want: []string{"blocker Pod/p container app exited with OOMKilled (exit code 137)"},
			logs: &LogWant{Pod: "p", Container: "app"},
		},
		{
			name: "container exited once",
			obj:  `{"kind":"Pod","metadata":{"name":"p"},"status":{"containerStatuses":[{"name":"app","state":{"terminated":{"reason":"Error","exitCode":2}}}]}}`,
			want: []string{"degraded Pod/p container app exited with Error (exit code 2)"},
			logs: &LogWant{Pod: "p", Container: "app"},
		},
		{
			name: "init container slow",
			obj:  `{"kind":"Pod","metadata":{"name":"p"},"status":{"initContainerStatuses":[{"name":"wait","state":{"running":{"startedAt":"2026-12-11T11:50:00Z"}}}]}}`,
			want: []string{"warning Pod/p init container wait has been running for 10m"},
			logs: &LogWant{Pod: "p", Container: "wait"},
		},
		{
			name: "init container fresh",
			obj:  `{"kind":"Pod","metadata":{"name":"p"},"status":{"initContainerStatuses":[{"name":"wait","state":{"running":{"startedAt":"2026-12-11T11:59:30Z"}}}]}}`,
			none: []string{"wait"},
		},
		{
			name: "recent restart",
			obj: `{"kind":"Pod","metadata":{"name":"p"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}],"containerStatuses":[{"name":"app","restartCount":3,"ready":true,
				"state":{"running":{}},"lastState":{"terminated":{"reason":"Error","exitCode":2,"finishedAt":"2026-12-11T11:40:00Z"}}}]}}`,
			want: []string{"degraded Pod/p container app restarted 3 times, last terminated with Error (exit code 2)"},
		},
		{
			name: "old restart is quiet",
			obj: `{"kind":"Pod","metadata":{"name":"p"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}],"containerStatuses":[{"name":"app","restartCount":3,"ready":true,
				"state":{"running":{}},"lastState":{"terminated":{"reason":"Error","exitCode":2,"finishedAt":"2026-12-10T11:40:00Z"}}}]}}`,
			none: []string{"restarted"},
		},
		{
			name: "running but not ready",
			obj:  `{"kind":"Pod","metadata":{"name":"p"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"False"}],"containerStatuses":[{"name":"app","ready":false,"state":{"running":{}}}]}}`,
			events: []string{
				`{"type":"Warning","reason":"Unhealthy","message":"old probe","lastTimestamp":"2026-12-11T11:00:00Z"}`,
				`{"type":"Warning","reason":"Unhealthy","message":"Readiness probe failed: 503","lastTimestamp":"2026-12-11T11:59:00Z"}`,
			},
			want: []string{"degraded Pod/p pod is running but not ready: containers not ready: app", "Unhealthy: Readiness probe failed: 503"},
			none: []string{"old probe"},
			logs: &LogWant{Pod: "p", Container: "app"},
		},
		{
			name:   "healthy pod ignores old events",
			obj:    `{"kind":"Pod","metadata":{"name":"p"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}`,
			events: []string{`{"type":"Warning","reason":"FailedMount","message":"gone now"}`},
		},
		{
			name:   "pending pod, mount failure",
			obj:    `{"kind":"Pod","metadata":{"name":"p"},"status":{"phase":"Pending"}}`,
			events: []string{`{"type":"Warning","reason":"FailedMount","message":"MountVolume.SetUp failed","count":3,"lastTimestamp":"2026-12-11T11:58:00Z"}`, `{"type":"Normal","reason":"FailedScheduling"}`, `{"type":"Warning","reason":"Odd"}`},
			want:   []string{"blocker Pod/p FailedMount: MountVolume.SetUp failed | seen 3 times, last 2m ago"},
			none:   []string{"Odd"},
		},
		{
			name: "deployment short of replicas",
			obj:  `{"kind":"Deployment","metadata":{"name":"web","generation":3},"spec":{"replicas":3,"paused":true},"status":{"observedGeneration":2,"readyReplicas":1,"updatedReplicas":2}}`,
			want: []string{"degraded Deployment/web only 1/3 replicas are ready", "warning Deployment/web rollout incomplete: 2/3", "rollout is paused", "generation 3, observed 2"},
		},
		{
			name: "deployment with nothing ready",
			obj:  `{"kind":"Deployment","metadata":{"name":"web"},"spec":{"replicas":2},"status":{"updatedReplicas":2,"conditions":[{"type":"Progressing","status":"False","reason":"ProgressDeadlineExceeded","message":"timed out"},{"type":"Available","status":"False","reason":"MinimumReplicasUnavailable"}]}}`,
			want: []string{"blocker Deployment/web no replicas are ready (0/2)", "blocker Deployment/web condition Progressing is False (ProgressDeadlineExceeded) | timed out", "degraded Deployment/web condition Available is False"},
		},
		{
			name:   "deployment failing to create pods",
			obj:    `{"kind":"Deployment","metadata":{"name":"web"},"spec":{"replicas":2},"status":{"readyReplicas":1,"updatedReplicas":2}}`,
			events: []string{`{"type":"Warning","reason":"FailedCreate","message":"exceeded quota: q","lastTimestamp":"2026-12-11T11:59:00Z"}`},
			want:   []string{"degraded Deployment/web FailedCreate: exceeded quota: q"},
		},
		{
			name: "scaled to zero is fine",
			obj:  `{"kind":"Deployment","metadata":{"name":"web"},"spec":{"replicas":0}}`,
			none: []string{"Deployment"},
		},
		{
			name:   "healthy deployment ignores old events",
			obj:    `{"kind":"Deployment","metadata":{"name":"web"},"spec":{"replicas":2},"status":{"readyReplicas":2,"updatedReplicas":2}}`,
			events: []string{`{"type":"Warning","reason":"FailedCreate","message":"old"}`},
		},
		{
			name: "daemonset",
			obj:  `{"kind":"DaemonSet","metadata":{"name":"ds"},"status":{"desiredNumberScheduled":3,"numberReady":2,"updatedNumberScheduled":3}}`,
			want: []string{"degraded DaemonSet/ds only 2/3 replicas are ready"},
		},
		{
			name: "statefulset down",
			obj:  `{"kind":"StatefulSet","metadata":{"name":"db"},"spec":{"replicas":1}}`,
			want: []string{"blocker StatefulSet/db no replicas are ready (0/1)"},
		},
		{
			name: "owned replicaset defers to its deployment",
			obj:  `{"kind":"ReplicaSet","metadata":{"name":"rs","ownerReferences":[{"kind":"Deployment","name":"d","controller":true}]},"spec":{"replicas":2}}`,
			none: []string{"ReplicaSet"},
		},
		{
			name: "bare replicaset",
			obj:  `{"kind":"ReplicaSet","metadata":{"name":"rs"},"spec":{"replicas":2},"status":{"replicas":2,"readyReplicas":1}}`,
			want: []string{"degraded ReplicaSet/rs only 1/2"},
		},
		{
			name: "failed job",
			obj:  `{"kind":"Job","metadata":{"name":"j"},"spec":{"suspend":true},"status":{"failed":6,"conditions":[{"type":"Failed","status":"True","reason":"BackoffLimitExceeded","message":"Job has reached the specified backoff limit"}]}}`,
			want: []string{"blocker Job/j job failed (BackoffLimitExceeded) | Job has reached the specified backoff limit; 6 failed pods, 0 succeeded", "warning Job/j suspended"},
		},
		{
			name: "suspended cronjob",
			obj:  `{"kind":"CronJob","metadata":{"name":"c"},"spec":{"suspend":true}}`,
			want: []string{"warning CronJob/c suspended"},
		},
		{
			name:   "pending pvc",
			obj:    `{"kind":"PersistentVolumeClaim","metadata":{"name":"data"},"status":{"phase":"Pending"}}`,
			events: []string{`{"type":"Warning","reason":"ProvisioningFailed","message":"storageclass \"fast\" not found"}`},
			want:   []string{"blocker PersistentVolumeClaim/data claim is Pending", `ProvisioningFailed: storageclass "fast" not found`},
		},
		{
			name: "lost pvc",
			obj:  `{"kind":"PersistentVolumeClaim","metadata":{"name":"data"},"status":{"phase":"Lost"}}`,
			want: []string{"claim is Lost"},
		},
		{
			name:   "bound pvc",
			obj:    `{"kind":"PersistentVolumeClaim","metadata":{"name":"data"},"status":{"phase":"Bound"}}`,
			events: []string{`{"type":"Warning","reason":"ProvisioningFailed","message":"old"}`},
		},
		{
			name: "node not ready",
			obj: `{"kind":"Node","metadata":{"name":"n1"},"spec":{"unschedulable":true},"status":{"conditions":[
				{"type":"Ready","status":"Unknown","reason":"NodeStatusUnknown","message":"kubelet stopped posting status"},
				{"type":"MemoryPressure","status":"True","message":"low memory"}]}}`,
			want: []string{"blocker Node/n1 node is NotReady (NodeStatusUnknown) | kubelet stopped posting status", "warning Node/n1 node reports MemoryPressure", "cordoned"},
		},
		{
			name: "custom resource not ready",
			obj:  `{"kind":"Widget","metadata":{"name":"w"},"status":{"conditions":[{"type":"Ready","status":"False","reason":"Broken","message":"no db"},{"type":"Stalled","status":"True"},{"type":"Healthy","status":"True"}]}}`,
			want: []string{"degraded Widget/w condition Ready is False (Broken) | no db", "blocker Widget/w condition Stalled is True"},
			none: []string{"Healthy"},
		},
		{
			name: "stuck deleting",
			obj:  `{"kind":"Namespace","metadata":{"name":"ns","deletionTimestamp":"2026-12-11T11:00:00Z","finalizers":["kubernetes","foo/bar"]}}`,
			want: []string{"degraded Namespace/ns stuck deleting for 1h, held by finalizers | kubernetes, foo/bar"},
		},
		{
			name: "slow delete without finalizers",
			obj:  `{"kind":"Pod","metadata":{"name":"p","deletionTimestamp":"2026-12-11T11:58:00Z"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}`,
			want: []string{"warning Pod/p deleting for 2m"},
		},
		{
			name: "just deleted",
			obj:  `{"kind":"Pod","metadata":{"name":"p","deletionTimestamp":"2026-12-11T11:59:50Z","finalizers":["x"]}}`,
			none: []string{"deleting"},
		},
		{
			name: "hostile text stays on one line",
			obj:  `{"kind":"Pod","metadata":{"name":"p"},"status":{"phase":"Failed","reason":"Evicted","message":"a\n\u001b[31mred\r\n# fake heading"}}`,
			want: []string{"pod failed: Evicted | a [31mred # fake heading"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fs := Check(parse(t, tc.obj), events(t, tc.events...), now)
			got := text(fs)
			for _, w := range tc.want {
				if !strings.Contains(got, w) {
					t.Errorf("missing %q in:\n%s", w, got)
				}
			}
			for _, n := range tc.none {
				if strings.Contains(got, n) {
					t.Errorf("unexpected %q in:\n%s", n, got)
				}
			}
			if len(tc.want) == 0 && len(tc.none) == 0 && len(fs) != 0 {
				t.Errorf("want no findings, got:\n%s", got)
			}
			if tc.logs != nil {
				if i := slices.IndexFunc(fs, func(f Finding) bool { return f.Logs != nil }); i < 0 || *fs[i].Logs != *tc.logs {
					t.Errorf("log request = %+v, want %+v", fs, *tc.logs)
				}
			}
			for _, f := range fs {
				for _, s := range append([]string{f.Summary}, f.Evidence...) {
					if strings.ContainsAny(s, "\n\r\x1b") {
						t.Errorf("control character in %q", s)
					}
				}
			}
		})
	}
}

func TestCleanTruncates(t *testing.T) {
	t.Parallel()
	got := clean(strings.Repeat("é", maxText+50))
	if r := []rune(got); len(r) != maxText+1 || r[len(r)-1] != '…' {
		t.Errorf("clean kept %d runes", len(r))
	}
}

func TestRank(t *testing.T) {
	t.Parallel()
	fs := []Finding{
		{Severity: Warning, Ref: "A/a", Depth: 3, Summary: "w"},
		{Severity: Blocker, Ref: "D/d", Depth: 0, Summary: "shallow blocker"},
		{Severity: Degraded, Ref: "B/b", Depth: 1, Summary: "d1"},
		{Severity: Blocker, Ref: "P/p", Depth: 2, Summary: "b2 z"},
		{Severity: Blocker, Ref: "P/p", Depth: 2, Summary: "b2 a"},
		{Severity: Degraded, Ref: "C/c", Depth: 2, Summary: "d2"},
	}
	Rank(fs)
	got := make([]string, 0, len(fs))
	for _, f := range fs {
		got = append(got, f.Summary)
	}
	want := []string{"b2 a", "b2 z", "shallow blocker", "d2", "d1", "w"}
	if !slices.Equal(got, want) {
		t.Errorf("order = %v, want %v", got, want)
	}
	// The order doesn't depend on the input order.
	slices.Reverse(fs)
	Rank(fs)
	for i, f := range fs {
		if f.Summary != want[i] {
			t.Errorf("reversed input: position %d is %q, want %q", i, f.Summary, want[i])
		}
	}
}

func TestSeverityString(t *testing.T) {
	t.Parallel()
	for sev, want := range map[Severity]string{Warning: "warning", Degraded: "degraded", Blocker: "blocker", 0: "unknown"} {
		if got := sev.String(); got != want {
			t.Errorf("Severity(%d) = %q, want %q", sev, got, want)
		}
	}
}

func TestStatus(t *testing.T) {
	t.Parallel()
	for obj, want := range map[string]string{
		`{"kind":"Deployment","spec":{"replicas":3},"status":{"readyReplicas":3}}`:   "3/3 ready",
		`{"kind":"DaemonSet","status":{"desiredNumberScheduled":4,"numberReady":3}}`: "3/4 ready",
		`{"kind":"Pod","status":{"phase":"Running"}}`:                                "Running",
		`{"kind":"Job","status":{"succeeded":1}}`:                                    "1 succeeded",
		`{"kind":"ConfigMap"}`: "",
	} {
		if got := Status(parse(t, obj)); got != want {
			t.Errorf("Status(%s) = %q, want %q", obj, got, want)
		}
	}
}

func TestAgo(t *testing.T) {
	t.Parallel()
	for d, want := range map[time.Duration]string{-time.Second: "0s", 45 * time.Second: "45s", 5 * time.Minute: "5m", 3 * time.Hour: "3h", 72 * time.Hour: "3d"} {
		if got := ago(d); got != want {
			t.Errorf("ago(%v) = %q, want %q", d, got, want)
		}
	}
}
