// Package mcpserver assembles kubemcp's MCP server from its parts.
//
// A fixed set of generic tools covers every kind a cluster serves, with the
// kind passed as an argument and resolved against the live registry, so a
// newly installed CRD is usable as soon as the API server serves it.
//
// The parts live in subpackages: kube (clusters, queries and rendering,
// shared by all), tools (what read and write tools share), tools/read,
// tools/write (only with --allow-write), resources and prompts. This
// package wires them to one MCP server, owns its identity and instructions,
// and dispatches completion requests to resources and prompts.
package mcpserver
