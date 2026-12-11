// Package timeline turns what Kubernetes records about changes into one
// chronological list: managedFields entries (who set which fields, and
// when), creation and deletion times, and entries other sources supply,
// such as events, rollouts and container restarts.
//
// It is pure: it works on metadata and values the caller fetched, does no
// I/O, and is deterministic for a given input and clock. It never sees
// Secret or ConfigMap values; for those kinds it reports data keys only.
package timeline
