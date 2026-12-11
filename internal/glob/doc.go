// Package glob matches names against shell-style wildcard patterns, for
// selecting kubeconfig contexts by name (--allow-write=dev-*). Unlike
// path.Match, a star crosses every character, slashes and colons included,
// because context names are often ARNs such as
// arn:aws:eks:us-east-1:123456789012:cluster/prod.
package glob
