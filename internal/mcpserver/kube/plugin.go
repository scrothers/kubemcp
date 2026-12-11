package kube

import (
	"fmt"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// pluginLines is how many lines of plugin output an error quotes.
const pluginLines = 20

// execError matches client-go's errors for a credential plugin that
// couldn't run or failed; it formats them as strings, so there is no type
// to match instead.
var execError = regexp.MustCompile(`exec: executable (\S+) (not found|failed with exit code \d+)`)

// execMissing matches a plugin given by a path that doesn't exist or can't run.
var execMissing = regexp.MustCompile(`exec: fork/exec (\S+): (no such file or directory|permission denied)`)

// pluginFixes are the usual fixes for well-known credential plugins.
var pluginFixes = map[string]string{
	"aws":                    "the AWS session may have expired: run aws sso login (with the profile the kubeconfig uses), or refresh the credentials",
	"aws-iam-authenticator":  "the AWS session may have expired: run aws sso login, or refresh the credentials",
	"gke-gcloud-auth-plugin": "run gcloud auth login, and check gcloud config get-value project",
	"gcloud":                 "run gcloud auth login",
	"kubelogin":              "run az login (or the kubelogin login mode the kubeconfig uses)",
	"az":                     "run az login",
	"oc":                     "run oc login",
}

// pluginHint explains a credential plugin failure, or returns "".
func (b *Backend) pluginHint(msg string) string {
	if strings.Contains(msg, "exec plugin cannot support interactive mode") {
		return fmt.Sprintf("the credential plugin for context %q needs a terminal to log in: run kubectl --context %s get ns once in a terminal, then retry", b.Name, b.Name)
	}
	if m := execMissing.FindStringSubmatch(msg); m != nil {
		return fmt.Sprintf("the credential plugin %s for context %q can't run (%s): install it, or fix the exec command in the kubeconfig", m[1], b.Name, m[2])
	}
	m := execError.FindStringSubmatch(msg)
	if m == nil {
		return ""
	}
	plugin := filepath.Base(m[1])
	if m[2] == "not found" {
		return fmt.Sprintf("the credential plugin %s is not on kubemcp's PATH. MCP clients often start servers with a reduced PATH: set PATH (or the plugin's full path) in the client's server config", plugin)
	}
	var parts []string
	parts = append(parts, fmt.Sprintf("the credential plugin %s failed for context %q", plugin, b.Name))
	if fix, ok := pluginFixes[plugin]; ok {
		parts = append(parts, fix)
	}
	hint := strings.Join(parts, "; ")
	if out := b.pluginOutput(); len(out) > 0 {
		hint += "\n  " + plugin + " said:\n    " + strings.Join(out, "\n    ")
	}
	return hint
}

// pluginOutput is what the plugin wrote to stderr in this attempt, give or
// take: the lines from the last two request timeouts.
func (b *Backend) pluginOutput() []string {
	if b.PluginOutput == nil {
		return nil
	}
	window := max(2*b.Timeout, time.Minute)
	return b.PluginOutput(time.Now().Add(-window), pluginLines)
}
