package read

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/output"
)

// Annotations a Deployment's rollout history lives in.
const (
	RevisionAnnotation    = "deployment.kubernetes.io/revision"
	ChangeCauseAnnotation = "kubernetes.io/change-cause"
	// PodTemplateHashLabel is the label a Deployment adds to each
	// ReplicaSet's template; it is no part of the revision itself.
	PodTemplateHashLabel = "pod-template-hash"
)

// Revision is one entry of a workload's rollout history.
type Revision struct {
	Number      int64
	ChangeCause string
	// Template is the revision's pod template, as the workload's
	// spec.template would hold it.
	Template map[string]any
	// Source is the ReplicaSet or ControllerRevision holding the revision.
	Source *unstructured.Unstructured
}

// Revisions returns a workload's rollout history, oldest first: a
// Deployment's ReplicaSets, or a StatefulSet's or DaemonSet's
// ControllerRevisions, controlled by obj.
func (s *Tools) Revisions(ctx context.Context, q kube.Query, obj *unstructured.Unstructured) ([]Revision, error) {
	h, err := s.history(ctx, q, obj)
	return h.revs, err
}

// history is a workload's revisions, with what the listing left out.
type history struct {
	revs []Revision
	// capped: the listing stopped at maxRevisions objects.
	capped bool
	// unnumbered counts objects that carry no revision number, which are
	// not revisions and so are left out of revs.
	unnumbered int
}

// notes says what the history leaves out.
func (h history) notes() []string {
	var notes []string
	if h.capped {
		notes = append(notes, fmt.Sprintf("History read stopped at %d objects; older revisions may be missing.", maxRevisions))
	}
	if h.unnumbered > 0 {
		notes = append(notes, fmt.Sprintf("%d objects without a revision number were skipped.", h.unnumbered))
	}
	return notes
}

func (s *Tools) history(ctx context.Context, q kube.Query, obj *unstructured.Unstructured) (history, error) {
	selector, err := workloadSelector(obj)
	if err != nil {
		return history{}, err
	}
	child := "controllerrevisions.apps"
	if q.Kind.GVK.Kind == "Deployment" {
		child = "replicasets.apps"
	}
	_, k, err := s.Clusters.Resolve(ctx, q.Backend.Name, child)
	if err != nil {
		return history{}, err
	}
	lq := kube.Query{Backend: q.Backend, Kind: k, Namespace: obj.GetNamespace()}
	items, capped, err := kube.ListAll(ctx, lq.Client(), metav1.ListOptions{LabelSelector: selector}, maxRevisions)
	if err != nil {
		return history{}, lq.WrapErr(err)
	}
	h := history{capped: capped}
	for i := range items {
		item := &items[i]
		if !controlledBy(item, obj) {
			continue
		}
		rev := Revision{Source: item, ChangeCause: item.GetAnnotations()[ChangeCauseAnnotation]}
		if child == "replicasets.apps" {
			rev.Number, _ = strconv.ParseInt(item.GetAnnotations()[RevisionAnnotation], 10, 64)
			rev.Template, _, _ = unstructured.NestedMap(item.Object, "spec", "template")
			if labels, ok, _ := unstructured.NestedStringMap(rev.Template, "metadata", "labels"); ok {
				delete(labels, PodTemplateHashLabel)
				_ = unstructured.SetNestedStringMap(rev.Template, labels, "metadata", "labels")
			}
		} else {
			rev.Number, _, _ = unstructured.NestedInt64(item.Object, "revision")
			rev.Template, _, _ = unstructured.NestedMap(item.Object, "data", "spec", "template")
			delete(rev.Template, "$patch")
		}
		if rev.Number == 0 {
			// A ReplicaSet the Deployment never numbered would sort first and
			// pose as revision 0, shifting which one is "previous".
			h.unnumbered++
			continue
		}
		h.revs = append(h.revs, rev)
	}
	slices.SortFunc(h.revs, func(a, b Revision) int { return cmp.Compare(a.Number, b.Number) })
	return h, nil
}

// maxRevisions bounds how many ReplicaSets or ControllerRevisions a
// history lists; revisionHistoryLimit defaults to 10.
const maxRevisions = 1000

// FindRevision picks a revision from a history: number, or with 0 the
// one before the newest, as kubectl rollout undo does.
func FindRevision(revs []Revision, number int64) (Revision, error) {
	if number == 0 {
		if len(revs) < 2 {
			return Revision{}, errors.New("no previous revision to roll back to")
		}
		return revs[len(revs)-2], nil
	}
	for _, r := range revs {
		if r.Number == number {
			return r, nil
		}
	}
	nums := make([]string, len(revs))
	for i, r := range revs {
		nums[i] = strconv.FormatInt(r.Number, 10)
	}
	return Revision{}, fmt.Errorf("revision %d not found; history has %s", number, cmp.Or(strings.Join(nums, ", "), "none"))
}

// workloadSelector returns a workload's spec.selector as a label
// selector string.
func workloadSelector(obj *unstructured.Unstructured) (string, error) {
	raw, _, _ := unstructured.NestedMap(obj.Object, "spec", "selector")
	var ls metav1.LabelSelector
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(raw, &ls); err != nil {
		return "", fmt.Errorf("%s/%s: spec.selector: %w", strings.ToLower(obj.GetKind()), obj.GetName(), err)
	}
	sel, err := metav1.LabelSelectorAsSelector(&ls)
	if err != nil {
		return "", fmt.Errorf("%s/%s: spec.selector: %w", strings.ToLower(obj.GetKind()), obj.GetName(), err)
	}
	return sel.String(), nil
}

// controlledBy reports whether owner is child's controller.
func controlledBy(child, owner *unstructured.Unstructured) bool {
	for _, ref := range child.GetOwnerReferences() {
		if ref.UID == owner.GetUID() && ref.Controller != nil && *ref.Controller {
			return true
		}
	}
	return false
}

// TemplateImages lists a pod template's container images as
// name=image, for messages.
func TemplateImages(template map[string]any) string {
	cs, _, _ := unstructured.NestedSlice(template, "spec", "containers")
	var imgs []string
	for _, c := range cs {
		if m, ok := c.(map[string]any); ok {
			imgs = append(imgs, fmt.Sprintf("%v=%v", m["name"], m["image"]))
		}
	}
	return strings.Join(imgs, ",")
}

// rolloutHistory renders a workload's history, as kubectl rollout history
// does, or one revision's pod template.
func (s *Tools) rolloutHistory(ctx context.Context, q kube.Query, revision int64) (string, error) {
	obj, err := q.Get(ctx)
	if err != nil {
		return "", err
	}
	h, err := s.history(ctx, q, obj)
	if err != nil {
		return "", err
	}
	revs := h.revs
	ref := kube.KindRef(q.Kind) + "/" + q.Name
	notes := strings.Join(h.notes(), "\n")
	if notes != "" {
		notes = "\n" + notes
	}
	if revision > 0 {
		rev, err := FindRevision(revs, revision)
		if err != nil {
			return "", err
		}
		tmpl, err := output.Encode(rev.Template, output.FormatYAML)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s with revision #%d\nChange cause: %s\nPod Template:\n%s", ref, rev.Number, cmp.Or(rev.ChangeCause, "<none>"), indentLines(tmpl, "  ")), nil
	}
	if len(revs) == 0 {
		return ref + ": no rollout history found" + notes, nil
	}
	current := currentRevision(q, obj, revs)
	rows := make([][]string, 0, len(revs))
	for _, r := range revs {
		n := strconv.FormatInt(r.Number, 10)
		if r.Number == current {
			n += " (current)"
		}
		rows = append(rows, []string{n, cmp.Or(r.ChangeCause, "<none>"), TemplateImages(r.Template)})
	}
	table := strings.TrimSuffix(output.Columns([]string{"REVISION", "CHANGE-CAUSE", "IMAGES"}, rows), "\n")
	return ref + "\n" + table + notes, nil
}

// currentRevision is the revision a workload runs now, or 0 if unknown.
func currentRevision(q kube.Query, obj *unstructured.Unstructured, revs []Revision) int64 {
	if q.Kind.GVK.Kind == "Deployment" {
		n, _ := strconv.ParseInt(obj.GetAnnotations()[RevisionAnnotation], 10, 64)
		return n
	}
	name, _, _ := unstructured.NestedString(obj.Object, "status", "updateRevision")
	for _, r := range revs {
		if r.Source.GetName() == name {
			return r.Number
		}
	}
	if len(revs) > 0 && q.Kind.GVK.Kind == "DaemonSet" {
		return revs[len(revs)-1].Number
	}
	return 0
}
