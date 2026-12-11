package kube

import (
	"context"
	"strings"

	"github.com/scrothers/kubemcp/internal/cluster"
)

// CollectWarnings returns a context whose API requests record the
// server's Warning headers, and a func that renders them as "Warning: …"
// lines, or "" if there were none.
func CollectWarnings(ctx context.Context) (context.Context, func() string) {
	ctx, w := cluster.CollectWarnings(ctx)
	return ctx, func() string {
		list := w.List()
		if len(list) == 0 {
			return ""
		}
		return "Warning: " + strings.Join(list, "\nWarning: ")
	}
}
