// Package health judges how healthy a Kubernetes object looks. It is pure:
// it takes unstructured objects and their events, plus the current time,
// does no I/O, and returns Findings that a caller ranks and renders.
package health
