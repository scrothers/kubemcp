// Package textdiff produces unified line diffs using Myers' O(ND)
// algorithm, sized for Kubernetes manifests: inputs whose edit distance
// exceeds a bound get a summary instead of a quadratic-memory diff.
package textdiff
