// Package prompts holds kubemcp's MCP prompts: debug-pod, debug-rollout,
// namespace-health and review-manifest. Each gathers evidence by running
// read tools and embeds their output in the prompt, then completes its
// arguments from the cluster.
package prompts
