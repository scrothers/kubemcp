// Package registry maintains a live catalog of the API kinds a cluster serves.
//
// A Registry builds an immutable Snapshot from API discovery, watches
// CustomResourceDefinitions and APIServices for changes, and publishes a
// Change to subscribers whenever the set of kinds differs from the previous
// snapshot. Everything kubemcp exposes over MCP is projected from snapshots.
package registry
