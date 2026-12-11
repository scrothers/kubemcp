package write

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/yaml"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/registry"
)

const patchDescription = "Like `kubectl patch`: update fields of named objects with a strategic merge, JSON " +
	"merge or JSON patch (YAML accepted). type defaults to strategic for built-in kinds and merge for CRDs and " +
	"aggregated APIs, which don't support strategic merge. subresource patches e.g. status or scale."

type patchInput struct {
	Context     string `json:"context,omitempty" jsonschema:"kubeconfig context; omit for the default"`
	Resource    string `json:"resource" jsonschema:"kubectl patch arguments: TYPE NAME... or TYPE/NAME..."`
	Namespace   string `json:"namespace,omitempty" jsonschema:"-n: namespace; omit for the context's default namespace"`
	Patch       string `json:"patch" jsonschema:"-p: the patch, JSON or YAML"`
	Type        string `json:"type,omitempty" jsonschema:"--type: strategic, merge or json"`
	Subresource string `json:"subresource,omitempty" jsonschema:"--subresource: e.g. status or scale"`
	DryRun      bool   `json:"dryRun,omitempty" jsonschema:"server-side dry run: validate without changing anything"`
	Confirm     bool   `json:"confirm,omitempty" jsonschema:"set after the user approves the patch, for clients without confirmation prompts"`
}

func patchType(name string, k registry.Kind) (types.PatchType, error) {
	switch name {
	case "":
		if k.Source == registry.SourceBuiltin {
			return types.StrategicMergePatchType, nil
		}
		return types.MergePatchType, nil
	case "strategic":
		return types.StrategicMergePatchType, nil
	case "merge":
		return types.MergePatchType, nil
	case "json":
		return types.JSONPatchType, nil
	default:
		return "", fmt.Errorf("%w: type %q: want strategic, merge or json", kube.ErrArgs, name)
	}
}

func (s *Tools) patch(ctx context.Context, req *mcp.CallToolRequest, in patchInput) (*mcp.CallToolResult, any, error) {
	if strings.TrimSpace(in.Patch) == "" {
		return nil, nil, fmt.Errorf("%w: patch is required", kube.ErrArgs)
	}
	body, err := yaml.YAMLToJSON([]byte(in.Patch))
	if err != nil {
		return nil, nil, fmt.Errorf("%w: patch is not valid JSON or YAML: %w", kube.ErrArgs, err)
	}
	b, targets, err := s.Clusters.NamedTargets(ctx, in.Context, in.Resource, "patch")
	if err != nil {
		return nil, nil, err
	}
	// Validate every target before the first write, so a bad one doesn't
	// abort after others were patched.
	patchTypes := make([]types.PatchType, len(targets))
	for i, t := range targets {
		if !t.Kind.Supports("patch") {
			return nil, nil, fmt.Errorf("%s does not support patch", t.Kind.Resource)
		}
		if patchTypes[i], err = patchType(in.Type, t.Kind); err != nil {
			return nil, nil, err
		}
		if patchTypes[i] == types.JSONPatchType && !s.RevealSecrets && t.Kind.GVK.Group == "" && t.Kind.GVK.Kind == "Secret" {
			if err := checkSecretJSONPatch(body); err != nil {
				return nil, nil, err
			}
		}
	}

	var actions []action
	var bad []string
	for i, t := range targets {
		base := kube.Query{Backend: b, Kind: t.Kind, Namespace: kube.NamespaceFor(b, t.Kind, in.Namespace, false)}
		for _, q := range t.Queries(base) {
			a, err := patchAction(ctx, q, patchTypes[i], body, in.Subresource)
			if err != nil {
				bad = append(bad, fmt.Sprintf("%s: %v", kube.KindRef(t.Kind)+"/"+q.Name, err))
				continue
			}
			actions = append(actions, a)
		}
	}
	if len(bad) > 0 {
		return nil, nil, fmt.Errorf("nothing was patched:\n  %s", strings.Join(bad, "\n  "))
	}
	return s.run(ctx, req, batch{
		b: b, actions: actions, dryRun: in.DryRun, confirm: in.Confirm, payload: body,
		headline: headlineFor("Patch", len(actions), "object(s)", b.Name),
	})
}

// checkSecretJSONPatch refuses JSON patch operations that read a Secret's
// values: copy or move out of data or stringData would surface a value in
// another field or in a validation error, and test would confirm a guess.
// Without --reveal-secrets those values never leave the cluster.
func checkSecretJSONPatch(body []byte) error {
	var ops []struct {
		Op   string `json:"op"`
		From string `json:"from"`
		Path string `json:"path"`
	}
	if err := json.Unmarshal(body, &ops); err != nil {
		return fmt.Errorf("%w: a json patch is a list of operations: %w", kube.ErrArgs, err)
	}
	for _, o := range ops {
		var read string
		switch o.Op {
		case "copy", "move":
			read = o.From
		case "test":
			read = o.Path
		default:
			continue
		}
		if secretValuePath(read) {
			return fmt.Errorf("%w: json patch %q of %q would read Secret data, which is redacted (--reveal-secrets is off)", kube.ErrArgs, o.Op, read)
		}
	}
	return nil
}

// secretValuePaths are the JSON pointers in a Secret that hold its values;
// kubectl apply copies data into the last-applied annotation.
var secretValuePaths = []string{
	"/data",
	"/stringData",
	"/metadata/annotations/kubectl.kubernetes.io~1last-applied-configuration",
}

// secretValuePath reports whether a JSON pointer names one of
// secretValuePaths, something inside one, or a parent that contains one
// (the whole document is "").
func secretValuePath(p string) bool {
	if p == "" {
		return true
	}
	for _, v := range secretValuePaths {
		if p == v || strings.HasPrefix(p, v+"/") || strings.HasPrefix(v, p+"/") {
			return true
		}
	}
	return false
}

// patchAction reads the object and prepares its patch. A patch to a
// subresource is analyzed only as far as the subresource shows.
func patchAction(ctx context.Context, q kube.Query, pt types.PatchType, body []byte, subresource string) (action, error) {
	var sub []string
	if subresource != "" {
		sub = []string{subresource}
	}
	before, err := q.Client().Get(ctx, q.Name, metav1.GetOptions{}, sub...)
	if err != nil {
		return action{}, q.WrapErr(err)
	}
	ref := kube.KindRef(q.Kind) + "/" + q.Name
	a := action{
		q: q, label: objLabel(q), verb: "patch", sub: subresource,
		do: func(ctx context.Context, dryRun bool) (outcome, error) {
			opts := metav1.PatchOptions{FieldManager: tools.FieldManager}
			if dryRun {
				opts.DryRun = []string{metav1.DryRunAll}
			}
			after, err := q.Client().Patch(ctx, q.Name, pt, body, opts, sub...)
			if err != nil {
				return outcome{}, fmt.Errorf("%s: %w", ref, q.WrapErr(err))
			}
			if reflect.DeepEqual(tools.Normalized(before), tools.Normalized(after)) {
				return outcome{line: ref + " patched (no change)" + dryRunSuffix(dryRun), noopLine: ref + " patched (no change)", after: after}, nil
			}
			return outcome{line: ref + " patched" + dryRunSuffix(dryRun), after: after}, nil
		},
	}
	if subresource == "" {
		a.live = before
	}
	return a, nil
}
