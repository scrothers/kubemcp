package read

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/scrothers/kubemcp/internal/mcpserver/kube"
	"github.com/scrothers/kubemcp/internal/mcpserver/tools"
	"github.com/scrothers/kubemcp/internal/output"
	"github.com/scrothers/kubemcp/internal/textdiff"
)

const diffDescription = "Like `kubectl diff --server-side -f`: show, as a unified diff, how the cluster would " +
	"change if the manifest were applied. Runs a server-side dry-run apply; nothing is changed. Secret values " +
	"are redacted but marked when they change."

func (s *Tools) diff(ctx context.Context, _ *mcp.CallToolRequest, in tools.ManifestInput) (*mcp.CallToolResult, any, error) {
	b, items, err := s.ManifestItems(ctx, in, "patch")
	if err != nil {
		return nil, nil, err
	}
	var out strings.Builder
	failed := false
	for _, it := range items {
		d, err := s.diffOne(ctx, b, it, in.Force)
		if err != nil {
			failed = true
			fmt.Fprintf(&out, "Error: %s: %v\n", it.Ref(), err)
			continue
		}
		out.WriteString(d)
	}
	if out.Len() == 0 {
		out.WriteString("No differences.\n")
	}
	res := tools.Text(out.String())
	res.IsError = failed
	return res, nil, nil
}

func (s *Tools) diffOne(ctx context.Context, b *kube.Backend, it tools.ManifestItem, force bool) (string, error) {
	if it.Err != nil {
		return "", it.Err
	}
	live, found, err := tools.LiveObject(ctx, b, it)
	if err != nil {
		return "", err
	}
	merged, err := tools.ServerApply(ctx, b, it, force, true)
	if err != nil {
		return "", err
	}
	liveText := ""
	if found {
		if liveText, err = s.diffText(live, nil); err != nil {
			return "", err
		}
	}
	mergedText, err := s.diffText(merged, changedSecretKeys(live, merged))
	if err != nil {
		return "", err
	}
	ref := it.Ref()
	if it.Obj.GetNamespace() != "" {
		ref = it.Obj.GetNamespace() + "/" + ref
	}
	return textdiff.Unified("live/"+ref, "merged/"+ref, liveText, mergedText, 3), nil
}

// diffText renders an object as YAML for diffing, with Secret values
// redacted unless revealed; keys in changed are marked.
func (s *Tools) diffText(u *unstructured.Unstructured, changed []string) (string, error) {
	c := &unstructured.Unstructured{Object: tools.Normalized(u)}
	output.Clean(c, s.RevealSecrets)
	if data, ok := c.Object["data"].(map[string]any); ok && !s.RevealSecrets && isSecret(c) {
		for _, k := range changed {
			if v, ok := data[k].(string); ok {
				data[k] = strings.TrimSuffix(v, ">") + ", changed>"
			}
		}
	}
	return output.Encode(c.Object, output.FormatYAML)
}

func isSecret(u *unstructured.Unstructured) bool {
	return u.GetAPIVersion() == "v1" && u.GetKind() == "Secret"
}

// changedSecretKeys lists the Secret data keys whose values differ between
// live and merged, which redaction would otherwise hide.
func changedSecretKeys(live, merged *unstructured.Unstructured) []string {
	if live == nil || !isSecret(merged) {
		return nil
	}
	before, _, _ := unstructured.NestedStringMap(live.Object, "data")
	after, _, _ := unstructured.NestedStringMap(merged.Object, "data")
	var keys []string
	for _, k := range slices.Sorted(maps.Keys(after)) {
		if old, ok := before[k]; ok && old != after[k] {
			keys = append(keys, k)
		}
	}
	return keys
}
