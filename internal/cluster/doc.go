// Package cluster loads kubeconfig contexts and builds the Kubernetes clients
// kubemcp needs for each one: a dynamic client for objects, a discovery client
// for the API surface, and a raw REST client for requests the typed and
// dynamic clients can't express, such as server-side Table rendering.
package cluster
