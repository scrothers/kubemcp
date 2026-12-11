// Package schema fetches the OpenAPI v3 documents a cluster publishes and
// renders a kind's fields as a compact, kubectl-explain-style text tree.
//
// Documents are cached per group-version, keyed by the server-relative URL
// the API server advertises. That URL carries a content hash, so a CRD
// change yields a new URL and the cache refetches without any explicit
// invalidation.
package schema
