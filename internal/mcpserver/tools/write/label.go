package write

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const labelDescription = "Like `kubectl label`: add, change or remove labels: changes like `app=web`, `tier-` " +
	"(remove). Changing an existing value needs overwrite. Targets named objects, a selector, or all."

const annotateDescription = "Like `kubectl annotate`: add, change or remove annotations: changes like " +
	"`team=payments`, `note-` (remove). Changing an existing value needs overwrite. Targets named objects, a " +
	"selector, or all."

type metadataInput struct {
	Context       string   `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource      string   `json:"resource" jsonschema:"TYPE [NAME...] or TYPE/NAME..."`
	Changes       []string `json:"changes" jsonschema:"each change is KEY=VALUE to set or KEY- to remove"`
	Namespace     string   `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	AllNamespaces bool     `json:"allNamespaces,omitempty" jsonschema:"-A: with selector or all, across all namespaces"`
	Selector      string   `json:"selector,omitempty" jsonschema:"-l: change the objects matching this label selector"`
	All           bool     `json:"all,omitempty" jsonschema:"--all: change every object of the type in the namespace"`
	Overwrite     bool     `json:"overwrite,omitempty" jsonschema:"--overwrite: allow replacing existing values"`
	DryRun        bool     `json:"dryRun,omitempty" jsonschema:"server-side dry run: validate without changing anything"`
	Confirm       bool     `json:"confirm,omitempty" jsonschema:"set after the user approves the changes, for clients without confirmation prompts"`
}

// metadataField is the map label and annotate edit.
type metadataField struct {
	field string // "labels" or "annotations"
	noun  string // "label" or "annotation"
	verb  string // "labeled" or "annotated"
}

var (
	labelsField      = metadataField{"labels", "label", "labeled"}
	annotationsField = metadataField{"annotations", "annotation", "annotated"}
)

func (s *Tools) label(ctx context.Context, req *mcp.CallToolRequest, in metadataInput) (*mcp.CallToolResult, any, error) {
	return s.editMetadata(ctx, req, in, labelsField)
}

func (s *Tools) annotate(ctx context.Context, req *mcp.CallToolRequest, in metadataInput) (*mcp.CallToolResult, any, error) {
	return s.editMetadata(ctx, req, in, annotationsField)
}

// metadataChanges is a parsed change list: values to set and keys to remove.
type metadataChanges struct {
	set    map[string]string
	remove []string
}

func parseChanges(changes []string, f metadataField) (metadataChanges, error) {
	c := metadataChanges{set: map[string]string{}}
	if len(changes) == 0 {
		return c, fmt.Errorf("%w: give at least one change, KEY=VALUE or KEY-", kube.ErrArgs)
	}
	for _, ch := range changes {
		key, value, isSet := strings.Cut(ch, "=")
		if !isSet {
			k, ok := strings.CutSuffix(ch, "-")
			if !ok {
				return c, fmt.Errorf("%w: %q: want KEY=VALUE or KEY-", kube.ErrArgs, ch)
			}
			key = k
		}
		if errs := validation.IsQualifiedName(key); len(errs) > 0 {
			return c, fmt.Errorf("%w: invalid %s key %q: %s", kube.ErrArgs, f.noun, key, strings.Join(errs, "; "))
		}
		if !isSet {
			if _, dup := c.set[key]; dup {
				return c, fmt.Errorf("%w: %s %q is both set and removed", kube.ErrArgs, f.noun, key)
			}
			c.remove = append(c.remove, key)
			continue
		}
		if slices.Contains(c.remove, key) {
			return c, fmt.Errorf("%w: %s %q is both set and removed", kube.ErrArgs, f.noun, key)
		}
		if f.field == "labels" {
			if errs := validation.IsValidLabelValue(value); len(errs) > 0 {
				return c, fmt.Errorf("%w: invalid label value %q: %s", kube.ErrArgs, value, strings.Join(errs, "; "))
			}
		}
		c.set[key] = value
	}
	return c, nil
}

func (s *Tools) editMetadata(ctx context.Context, req *mcp.CallToolRequest, in metadataInput, f metadataField) (*mcp.CallToolResult, any, error) {
	changes, err := parseChanges(in.Changes, f)
	if err != nil {
		return nil, nil, err
	}
	b, targets, err := s.Clusters.ResolveTargets(ctx, in.Context, in.Resource)
	if err != nil {
		return nil, nil, err
	}
	qs, err := kube.Select(ctx, b, targets, kube.Selection{
		Verb: "patch", Namespace: in.Namespace, AllNamespaces: in.AllNamespaces, Selector: in.Selector, All: in.All,
	})
	if err != nil {
		return nil, nil, err
	}
	if len(qs) == 0 {
		return tools.Text("No resources found.\n"), nil, nil
	}
	actions := make([]action, 0, len(qs))
	var bad []string
	for _, q := range qs {
		a, err := editAction(ctx, q, f, changes, in.Overwrite)
		if err != nil {
			bad = append(bad, fmt.Sprintf("%s/%s: %v", kube.KindRef(q.Kind), q.Name, err))
			continue
		}
		actions = append(actions, a)
	}
	if len(bad) > 0 {
		return nil, nil, fmt.Errorf("nothing was %s:\n  %s", f.verb, strings.Join(bad, "\n  "))
	}
	return s.run(ctx, req, batch{
		b: b, actions: actions, dryRun: in.DryRun, confirm: in.Confirm, payload: []byte(strings.Join(in.Changes, "\n")),
		headline: headlineFor(map[string]string{"labels": "Label", "annotations": "Annotate"}[f.field], len(actions), "object(s)", b.Name),
	})
}

// editAction reads one object and prepares a merge patch guarded by its
// resourceVersion, so a concurrent edit isn't silently overwritten. An
// object the changes leave as it is has nothing to write.
func editAction(ctx context.Context, q kube.Query, f metadataField, c metadataChanges, overwrite bool) (action, error) {
	obj, err := q.Get(ctx)
	if err != nil {
		return action{}, err
	}
	current := obj.GetLabels()
	if f.field == "annotations" {
		current = obj.GetAnnotations()
	}
	edits := map[string]any{}
	var notes []string
	for k, v := range c.set {
		old, exists := current[k]
		switch {
		case exists && old == v:
		case exists && !overwrite:
			// The old value isn't echoed: an annotation such as
			// last-applied-configuration can hold a Secret's data.
			return action{}, fmt.Errorf("%q already has a value, and overwrite is false", k)
		default:
			edits[k] = v
		}
	}
	for _, k := range c.remove {
		if _, exists := current[k]; !exists {
			notes = append(notes, fmt.Sprintf("%s %q not found.", f.noun, k))
			continue
		}
		edits[k] = nil
	}
	ref := kube.KindRef(q.Kind) + "/" + q.Name
	if len(edits) == 0 {
		return action{q: q, lead: notes, skip: fmt.Sprintf("%s not %s", ref, f.verb)}, nil
	}
	patch, err := json.Marshal(map[string]any{"metadata": map[string]any{
		"resourceVersion": obj.GetResourceVersion(), f.field: edits,
	}})
	if err != nil {
		return action{}, err
	}
	return action{
		q: q, label: objLabel(q), verb: "patch", live: obj, lead: notes,
		do: func(ctx context.Context, dryRun bool) (outcome, error) {
			after, err := q.Client().Patch(ctx, q.Name, types.MergePatchType, patch, patchOptions(dryRun))
			if err != nil {
				return outcome{}, fmt.Errorf("%s: %w", ref, q.WrapErr(err))
			}
			return outcome{line: ref + " " + f.verb + dryRunSuffix(dryRun), after: after}, nil
		},
	}, nil
}
