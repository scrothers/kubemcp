// Package resources serves cluster objects as MCP resources at
// k8s://CONTEXT plus their API server path, read as cleaned YAML, lists as
// kubectl get -o wide tables. It completes template variables by walking
// the API tree, and watches the resources clients subscribe to, notifying
// them when they change.
package resources
