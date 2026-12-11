// Package netpol evaluates Kubernetes NetworkPolicies: whether the policies
// that select a pod allow a given peer and port, and what they allow in
// general. It is pure: it takes unstructured NetworkPolicy objects and
// descriptions of the pods and namespaces involved, and does no I/O.
//
// Policies only act when the cluster's network plugin enforces them; the
// package can't tell whether it does.
package netpol
