// Package write holds kubemcp's tools that change cluster state: apply,
// create, patch, label, annotate, delete, scale, rollout restart, undo,
// pause and resume, debug, cordon, uncordon, drain, exec, cp and
// port_forward. Every object write is preflighted (an RBAC check, a server
// dry run and its blast radius from package impact) and confirmed by the
// user, through elicitation or confirm: true; dry runs return the report
// without asking, even on contexts the write gate leaves read-only.
package write
