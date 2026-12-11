// Package impact works out what a write to a Kubernetes object will hit
// beyond the object itself: pods restarted by a template change, Services
// that stop selecting a relabeled pod, PodDisruptionBudgets a drain runs
// into, HorizontalPodAutoscalers and GitOps controllers that will fight a
// change, and data lost when a claim is deleted.
//
// The analyzers are pure. They take unstructured objects the caller already
// fetched, do no I/O, and return Findings, so the same input always gives
// the same output. Counts come from specs, not from the live pods a
// controller is churning, so a confirmation prompt built from the findings
// stays the same between two identical calls.
package impact
