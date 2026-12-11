package write

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/scrothers/kubemcp/internal/impact"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const createDescription = "Like `kubectl create -f`: create the objects in a YAML or JSON manifest, failing for " +
	"any that already exist (use apply to create-or-update). Like `kubectl create job NAME --from=cronjob/X`, " +
	"fromCronJob starts a job from a cronjob's template instead."

var (
	jobGVK     = schema.GroupVersionKind{Group: "batch", Version: "v1", Kind: "Job"}
	cronJobGVK = schema.GroupVersionKind{Group: "batch", Version: "v1", Kind: "CronJob"}
)

type createInput struct {
	Context     string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Manifest    string `json:"manifest,omitempty" jsonschema:"the YAML or JSON manifest, as kubectl create -f would read it"`
	Namespace   string `json:"namespace,omitempty" jsonschema:"-n: namespace for objects that don't set one; must match those that do"`
	FromCronJob string `json:"fromCronJob,omitempty" jsonschema:"instead of a manifest: the cronjob whose template to run as a job"`
	JobName     string `json:"jobName,omitempty" jsonschema:"with fromCronJob: the new job's name (default: cronjob name plus a timestamp)"`
	DryRun      bool   `json:"dryRun,omitempty" jsonschema:"server-side dry run: validate without creating"`
	Confirm     bool   `json:"confirm,omitempty" jsonschema:"set after the user approves the creation, for clients without confirmation prompts"`
}

func (s *Tools) create(ctx context.Context, req *mcp.CallToolRequest, in createInput) (*mcp.CallToolResult, any, error) {
	switch {
	case in.FromCronJob != "" && in.Manifest != "":
		return nil, nil, fmt.Errorf("%w: give manifest or fromCronJob, not both", kube.ErrArgs)
	case in.FromCronJob != "":
		return s.createJobFromCronJob(ctx, req, in)
	case in.JobName != "":
		return nil, nil, fmt.Errorf("%w: jobName goes with fromCronJob", kube.ErrArgs)
	}
	b, items, err := s.ManifestItems(ctx, tools.ManifestInput{Context: in.Context, Manifest: in.Manifest, Namespace: in.Namespace}, "create")
	if err != nil {
		return nil, nil, err
	}
	actions := make([]action, 0, len(items))
	var bad []string
	for _, it := range items {
		if it.Err != nil {
			bad = append(bad, fmt.Sprintf("%s: %v", it.Ref(), it.Err))
			continue
		}
		actions = append(actions, createAction(b, it))
	}
	if len(bad) > 0 {
		return nil, nil, fmt.Errorf("nothing was created:\n  %s", strings.Join(bad, "\n  "))
	}
	return s.run(ctx, req, batch{
		b: b, actions: actions, dryRun: in.DryRun, confirm: in.Confirm, payload: []byte(in.Manifest),
		headline: headlineFor("Create", len(actions), "object(s)", b.Name),
	})
}

func createAction(b *kube.Backend, it tools.ManifestItem) action {
	q := it.Query(b)
	return action{
		q: q, label: it.Ref() + kube.InNamespace(q.Namespace), verb: "create",
		do: func(ctx context.Context, dryRun bool) (outcome, error) {
			got, err := q.Client().Create(ctx, it.Obj, createOptions(dryRun))
			switch {
			case apierrors.IsAlreadyExists(err):
				return outcome{}, fmt.Errorf("%s: %s %q already exists%s (use apply to update it)", it.Ref(), q.Kind.Resource, q.Name, kube.InNamespace(q.Namespace))
			case err != nil:
				return outcome{}, fmt.Errorf("%s: %w", it.Ref(), q.WrapErr(err))
			}
			return outcome{line: it.Ref() + " created" + dryRunSuffix(dryRun), after: got}, nil
		},
	}
}

func createOptions(dryRun bool) metav1.CreateOptions {
	opts := metav1.CreateOptions{FieldManager: tools.FieldManager}
	if dryRun {
		opts.DryRun = []string{metav1.DryRunAll}
	}
	return opts
}

// maxJobNameLen is the longest job name the job controller accepts: the name
// becomes a label value.
const maxJobNameLen = 63

// defaultJobName names a manual job NAME-manual-STAMP, truncating NAME so
// the whole name fits maxJobNameLen.
func defaultJobName(cronJob string, stamp int64) string {
	suffix := fmt.Sprintf("-manual-%d", stamp)
	base := strings.TrimRight(cronJob[:min(len(cronJob), maxJobNameLen-len(suffix))], "-.")
	return base + suffix
}

// createJobFromCronJob instantiates a cronjob's job template, as
// `kubectl create job --from=cronjob/X` does.
func (s *Tools) createJobFromCronJob(ctx context.Context, req *mcp.CallToolRequest, in createInput) (*mcp.CallToolResult, any, error) {
	name, ok := strings.CutPrefix(in.FromCronJob, "cronjob/")
	if !ok {
		name, ok = strings.CutPrefix(in.FromCronJob, "cj/")
	}
	if !ok || name == "" {
		return nil, nil, fmt.Errorf("%w: fromCronJob must look like cronjob/NAME", kube.ErrArgs)
	}
	b, err := s.Clusters.Backend(ctx, in.Context)
	if err != nil {
		return nil, nil, err
	}
	snap := b.Catalog.Snapshot()
	jobKind, okJob := snap.ForGVK(jobGVK)
	cronKind, okCron := snap.ForGVK(cronJobGVK)
	if !okJob || !okCron {
		return nil, nil, errors.New("batch/v1 jobs and cronjobs are not served (yet)")
	}
	ns := cmp.Or(in.Namespace, b.Namespace)
	cron, err := kube.Query{Backend: b, Kind: cronKind, Namespace: ns, Name: name}.Get(ctx)
	if err != nil {
		return nil, nil, err
	}
	tmpl, _, _ := unstructured.NestedMap(cron.Object, "spec", "jobTemplate")
	spec, _, _ := unstructured.NestedMap(tmpl, "spec")
	if spec == nil {
		return nil, nil, fmt.Errorf("cronjob %q has no jobTemplate.spec", name)
	}
	labels, _, _ := unstructured.NestedStringMap(tmpl, "metadata", "labels")
	annotations, _, _ := unstructured.NestedStringMap(tmpl, "metadata", "annotations")
	if annotations == nil {
		annotations = map[string]string{}
	}
	maps.Copy(annotations, map[string]string{"cronjob.kubernetes.io/instantiate": "manual"})
	jobName := cmp.Or(in.JobName, defaultJobName(name, s.Now().Unix()))

	job := &unstructured.Unstructured{Object: map[string]any{"spec": spec}}
	job.SetGroupVersionKind(jobGVK)
	job.SetName(jobName)
	job.SetNamespace(ns)
	job.SetLabels(labels)
	job.SetAnnotations(annotations)
	job.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: cronJobGVK.GroupVersion().String(), Kind: cronJobGVK.Kind,
		Name: cron.GetName(), UID: cron.GetUID(), Controller: tools.Ptr(true),
	}})
	q := kube.Query{Backend: b, Kind: jobKind, Namespace: ns, Name: jobName}
	ref := "job.batch/" + jobName
	return s.run(ctx, req, batch{
		b: b, dryRun: in.DryRun, confirm: in.Confirm,
		headline: headlineFor("Run", 1, "job from cronjob "+name, b.Name),
		actions: []action{{
			q: q, label: ref + kube.InNamespace(ns), verb: "create",
			do: func(ctx context.Context, dryRun bool) (outcome, error) {
				got, err := q.Client().Create(ctx, job, createOptions(dryRun))
				if err != nil {
					return outcome{}, q.WrapErr(err)
				}
				return outcome{line: ref + " created" + dryRunSuffix(dryRun), after: got}, nil
			},
		}},
		analyze: func(_ context.Context, pf *preflight, _ []outcome) {
			pf.add([]impact.Finding{{Level: impact.Info, Text: "starts the pods of cronjob " + name + " now, on top of its schedule"}})
		},
	})
}
