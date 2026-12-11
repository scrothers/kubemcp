# kubemcp

[![CI](https://github.com/scrothers/kubemcp/actions/workflows/ci.yml/badge.svg)](https://github.com/scrothers/kubemcp/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A Kubernetes MCP server that speaks kubectl and knows whatever your cluster serves.

Tools mirror kubectl commands, flags and output, so a model that knows kubectl
needs no explanation. Behind them, kubemcp resolves resource types against a live
catalog built from API discovery and the OpenAPI v3 schemas the API server
publishes, refreshed when CustomResourceDefinitions or APIServices change. Install
cert-manager and `get certificates`, `describe cert/web` and
`explain certificates.spec.issuerRef` work immediately, with no cert-manager-specific
code.

## Status

Early development. Read-only by default.

## Scope

kubemcp is deliberately small. It does three things: it exposes the Kubernetes API
to a local agent, it uses your own kubeconfig, and it uses nothing else.

- **Local only.** It talks over stdio to the client that launched it. It has no
  HTTP transport, not even on localhost, and no remote or multi-user mode. A
  network-facing kubemcp would lend your kubeconfig credentials, and with
  `--allow-write` also `exec` and `port-forward`, to anyone who could reach it.
  For remote access, go to the API server directly. It already handles
  authentication, RBAC and auditing per user. The one listener kubemcp opens is
  `port_forward`, and it is fixed to `127.0.0.1`.
- **No Helm.** Helm runs on the client: it renders charts and keeps its own release
  state. An agent with a shell can run `helm` itself. Whatever a chart installs is
  ordinary cluster objects, which kubemcp reads and watches like any others.
- **No per-project tools.** There's no cert-manager, Argo or Istio code. Their
  resources work through the same `get`, `describe`, `explain` and `events` as
  built-in kinds, because the catalog comes from the cluster.

If an agent needs something outside the Kubernetes API, it should use a shell
alongside kubemcp, rather than kubemcp growing to cover it.

## Install

Download a binary for Linux or macOS from
[Releases](https://github.com/scrothers/kubemcp/releases), or build it with Go
1.26 or later:

```sh
go install github.com/scrothers/kubemcp/cmd/kubemcp@latest
```

## Usage

kubemcp uses your kubeconfig and current context, like kubectl. Add it to an MCP
client; append flags such as `--context` or `--allow-write` to the command.

Claude Code:

```sh
claude mcp add kubemcp -- kubemcp
```

Claude Desktop, Cursor and other clients that take a JSON config:

```json
{
  "mcpServers": {
    "kubemcp": {
      "command": "kubemcp",
      "args": ["--context", "kind-dev"]
    }
  }
}
```

Use the full path to the binary if it isn't on the client's `PATH`. RBAC is the
real boundary: kubemcp acts as your kubeconfig user, so point it at a user with
only the access you want an agent to have. See [SECURITY.md](SECURITY.md) for
the security model.

## Tools

Tool names are bare (`get`, not `kubectl_get`): MCP clients such as Claude Code
already namespace them by server (`mcp__kubemcp__get`). For clients that don't, set
`--tool-prefix`.

| Tool | Like | Notes |
|---|---|---|
| `get` | `kubectl get` | `pods`, `pods a b`, `deploy/web svc/web`, `pods,svc`; `-o wide\|name\|yaml\|json\|jsonpath=…\|custom-columns=…` |
| `describe` | `kubectl describe` | metadata, owners and owned objects (Deployment → ReplicaSets → Pods; what an operator created for a custom resource), spec/status summary, conditions, container states, events |
| `logs` | `kubectl logs` | pod, `deploy/web`-style workloads, or a selector; `-c`, `--all-containers`, `-p`, `--tail`, `--since` |
| `explain` | `kubectl explain` | `deploy.spec.strategy`, `--recursive`, `--api-version`; works for CRDs |
| `api_resources` | `kubectl api-resources` | `--api-group`, `--namespaced`, `--verbs`, `-o wide\|name` |
| `events` | `kubectl events` | `--for pod/web-1`, `--types Warning`, `-A` |
| `diff` | `kubectl diff --server-side -f` | server-side dry-run apply; Secret values redacted but marked when changed |
| `rollout` | `kubectl rollout status\|history` | deployments, statefulsets, daemonsets; `timeout` waits up to 5m; `history` lists revisions with change causes and images, or one revision's template |
| `wait` | `kubectl wait` | `--for=delete\|create\|condition=Ready\|jsonpath={.status.phase}=Running`; up to 5m |
| `top` | `kubectl top` | pods (`--containers`, `--sort-by`) and nodes; needs metrics-server |
| `auth_can_i` | `kubectl auth can-i` | one or more verbs on a resource, subresource or non-resource URL, or `--list`; says when kubemcp's write gate would refuse what RBAC allows |
| `auth_whoami` | `kubectl auth whoami` | user, groups and extra attributes, and whether kubemcp writes to the context |
| `connect` | — | connect a context now and report its status; optional, since every tool connects on first use |
| `diagnose` | — | why an object is unhealthy, in one call: walks its owners and what it owns, checks conditions, container states, scheduling, volumes, missing ConfigMaps/Secrets and warning events, and returns the likely causes ranked, with previous-log tails from crashed containers |
| `trace` | — | why traffic doesn't reach a Service or pod: selector (with near-miss pods), EndpointSlices, target ports, and the NetworkPolicies on both ends, including egress DNS; `from` checks one client |
| `changes` | — | what changed recently, in a namespace or around one object (`deploy/web` follows its pods, revisions, HPA, PDBs, Services and mounted ConfigMaps/Secrets): who changed which fields (from managedFields), template diffs between revisions, restarts and notable events; `since` (default 1h, max 7d); ConfigMap and Secret changes name keys, never values |

With `--allow-write` (for the contexts it covers; see [Write access](#write-access)):

| Tool | Like | Notes |
|---|---|---|
| `apply` | `kubectl apply --server-side -f` | field manager `kubemcp`; `--dry-run=server`, `--force-conflicts`; multi-document manifests and Lists |
| `create` | `kubectl create -f` | fails on existing objects; `fromCronJob` is `create job --from=cronjob/X` |
| `patch` | `kubectl patch` | strategic (built-ins) or merge (CRDs) by default, or `json`; YAML accepted; `--subresource` |
| `label`, `annotate` | `kubectl label`, `kubectl annotate` | `k=v`, `k-`; `--overwrite`; names, `-l` or `--all` |
| `delete` | `kubectl delete` | names, `-l`, `--all`; `--cascade`, `--grace-period`, `--dry-run=server` |
| `scale` | `kubectl scale` | anything with a scale subresource, CRDs included; `--current-replicas` |
| `rollout` | `kubectl rollout restart\|undo\|pause\|resume` | adds these to the read-only actions; `undo` takes `revision` (`--to-revision`) and refuses paused deployments |
| `debug` | `kubectl debug POD --image --target` | an ephemeral container sharing the target's process namespace, for images without a shell; `exec` into it, or give `command` to run once; `--profile` (sysadmin is flagged as privileged in the confirmation) |
| `cordon`, `uncordon` | `kubectl cordon`, `kubectl uncordon` | node names or a selector |
| `drain` | `kubectl drain` | evicts through the Eviction API, retrying PodDisruptionBudget refusals until `timeout`; DaemonSet pods skipped by default; `force`, `deleteEmptydirData`, `disableEviction`, `podSelector`; the dry run names PDBs that would block |
| `exec` | `kubectl exec -- CMD` | non-interactive; stdout, stderr and exit code; `stdin`; timeout up to 10m |
| `cp` | `kubectl cp` | both directions via `tar` in the container; absolute local paths; links skipped; 512 MiB cap |
| `port_forward` | `kubectl port-forward` | pods, `svc/NAME`, workloads; named ports; runs in the background on 127.0.0.1 until `stop` or exit |

exec, cp and port_forward are write tools because they reach inside containers, and
the model could use them to change state.

Every tool takes an optional `context` naming a kubeconfig context.

### Preflight and confirmation

Every write that changes API objects (`apply`, `create`, `patch`, `label`,
`annotate`, `delete`, `scale`, `rollout` restart/undo/pause/resume, `debug`,
`cordon`, `uncordon`, `drain`) is preflighted before anything is written:

1. **RBAC**: a SelfSubjectAccessReview for each verb; a denial fails at once.
2. **Server dry run** of the exact write, so admission webhooks and validation
   reject it before it lands; a rejection fails at once.
3. **Blast radius**: pods a template change will restart and the image changes;
   PodDisruptionBudgets a drain would hit or a pod delete would bypass; Services,
   NetworkPolicies, PDBs or workloads whose selectors would stop matching; an HPA
   that would undo a scale; Argo CD or Flux managing the object, which could revert
   it; pods a delete cascades to; a PersistentVolume with reclaim policy `Delete`
   behind a deleted claim; Ingresses pointing at a deleted Service.
4. **Confirmation**: one prompt per call, listing the targets and the findings.
   Clients that support MCP elicitation show it to the user directly; other clients
   need the model to pass `confirm: true` after showing the user the report.

A call that touches several objects is dry-run in full first, so a bad target means
nothing is written. Writes that change nothing (an unchanged apply, cordoning a
cordoned node) skip the prompt. Results end with `Impact:` lines.

`dryRun: true` runs steps 1–3 and returns the report without writing or asking, and
it works on contexts `--allow-write` leaves read-only, since nothing is persisted
(RBAC still applies). The related-object checks need list access to Services,
NetworkPolicies, PDBs, HPAs, Ingresses and PersistentVolumes; without it the report
says what it couldn't check. `exec`, `cp` and `port_forward` don't change API
objects, so they aren't preflighted.

### Write access

`--allow-write` alone enables the write tools for every served context. Give it
patterns to enable them only for matching contexts; the rest stay read-only:

```sh
kubemcp --context kind-dev --context prod-eks --allow-write='kind-*'
kubemcp --allow-write='dev-*,staging-?' --allow-write='*sandbox*'
```

`*` matches any run of characters (slashes and colons included, so `*cluster/dev`
matches an EKS ARN), `?` one character, and `[a-z]` or `[!a-z]` a class. A write to
a read-only context fails before any request is made, unless it's a dry run. The context list in the
server's instructions marks those contexts `(read-only)`, and `auth_can_i` and
`auth_whoami` report the gate as well as RBAC.

## Resources

Every object is also an MCP resource. Its URI is `k8s://` followed by the
context and the object's API server path:

```
k8s://kind-dev/api/v1/namespaces/default/pods/web-1
k8s://kind-dev/apis/apps/v1/namespaces/default/deployments/web
k8s://kind-dev/apis/cert-manager.io/v1/clusterissuers/letsencrypt
k8s://kind-dev/api/v1/namespaces/default/pods?labelSelector=app%3Dweb
k8s://kind-dev/api/v1/namespaces/default/pods/web-1/log?container=web&tailLines=50
```

| Path | Content |
|---|---|
| (none: `k8s://CONTEXT`) | the context's status: state, server, kinds, last success, last error, API groups failing discovery; reading it doesn't connect |
| `/crds/KIND` | the CustomResourceDefinition behind a kind, written as in kubectl (`certs`, `Certificate.cert-manager.io`), with its full schema |
| `/version`, `/api`, `/apis`, `/apis/GROUP`, `/api/v1`, `/apis/GROUP/VERSION` | discovery, as YAML; the first three are listed for each context |
| `.../RESOURCE/NAME` | the object as cleaned YAML (`get -o yaml`: no managedFields, Secret values redacted) |
| `.../RESOURCE` | a list as `kubectl get -o wide` prints it (CRD printer columns included); `labelSelector`, `fieldSelector`, `limit` (default 500), `continue`, and `output=table\|name\|yaml\|json` (yaml and json give the full cleaned objects) |
| `.../NAME/status`, `.../NAME/scale` | those subresources |
| `.../pods/NAME/log` | a log snapshot; `container`, `tailLines` (default 200), `sinceSeconds`, `previous`, `timestamps` |
| `/changes/NAMESPACE` | the `changes` timeline for a namespace, as text; `since` (default 1h) |

Each part of the path can be completed: contexts, groups, versions, resources,
namespaces, names, subresources and containers. Context names are percent-encoded,
so `arn:aws:eks:…:cluster/prod` becomes `arn%3Aaws%3Aeks%3A…%3Acluster%2Fprod`. An
empty context (`k8s:///api/v1/...`) means the default context. `describe` prints
each object's URI, and `get` and `describe` results carry resource links to the
objects or lists they show.

Subscribing to a URI watches it: objects (and their status or scale), lists with
their selectors, and the discovery paths, which change when CRDs or aggregated APIs
come and go. Subscribers to the same URI share one API watch. Updates are sent at
most once a second per URI, and at most 50 URIs are watched at once. Logs and
`/version` can't be subscribed to. A `/changes/NAMESPACE` subscription watches the
namespace's events, workloads, Services and ConfigMaps (not Secrets, whose watch
would stream their values) and fires when any of them changes.

## Prompts

| Prompt | Arguments | What it does |
|---|---|---|
| `debug-pod` | `pod` [`namespace`] [`context`] | describe, recent logs and (after restarts) previous logs, then a diagnosis |
| `debug-rollout` | `resource` [`namespace`] [`context`] | rollout status, describe and the workload's pods, then why it's stuck |
| `namespace-health` | [`namespace`] [`context`] | workloads, pods, services, volumes and warnings, problems first |
| `review-manifest` | `path` [`context`] | has the model diff a manifest file and judge the risk, without applying |
| `incident` | [`resource`] [`symptom`] [`since`] [`namespace`] [`context`] | `diagnose` plus the `changes` timeline, then asks the model to tie the cause to a change, propose the smallest fix and preview it with a dry run; nothing is applied without approval |

All but `review-manifest` embed live cluster state, so the model starts from the evidence. In
Claude Code they're commands: `/mcp__kubemcp__debug-pod web-1 prod`.

## Contexts

Every served context gets its clients at startup, but only the default one
connects then; the others connect on first use, so a stale context costs nothing
until it's needed. A context is `not started`, `connecting`, `ready` or `failed`;
`k8s://CONTEXT` and the `connect` tool report which, with the last error. A failed
context keeps retrying in the background, and the next call after it recovers
works.

Each context shares one client-side rate limiter across its clients. Requests time
out after `--request-timeout` (30s); watches, log follows and exec, cp and
port-forward streams don't. `wait` and `rollout status` keep polling through
throttling, server errors and timeouts until their own deadline.

## Errors, warnings and limits

Problems the model should know about appear in tool output, with what to do next:

- An unreachable cluster, throttling (429), an expired login (401) or an RBAC
  denial (403) each get a hint.
- A failing credential plugin (aws, gke-gcloud-auth-plugin, kubelogin, …) is quoted:
  kubemcp keeps recent stderr output and includes what the plugin said, with the
  usual fix. A plugin missing from PATH (MCP clients often start servers with a
  reduced one) or one that needs a terminal says so.
- When API groups fail discovery, "no such kind" errors name them; `top` tells a
  failing metrics API from a missing one.
- API `Warning` headers, such as deprecated versions, are appended as `Warning:`
  lines.

Output is capped at 256 KiB. Continue tokens and per-object errors are always
kept, `yaml`/`json` lists are cut between items, and logs keep their newest lines.
`events` reads up to 5000, `top` shows up to 500 rows, and `delete` and `label` by
selector refuse more than 1000 matches.

`wait`, `rollout status`, `exec`, `cp`, `debug` and `drain` report progress to
clients that ask for it. Logs go to stderr; MCP's logging feature is deprecated
(SEP-2577) and isn't used.

## Flags

| Flag | Default | Meaning |
|---|---|---|
| `--kubeconfig` | standard loading rules | kubeconfig path |
| `--context` | current context | context to serve; repeatable, and the first connects at startup |
| `--request-timeout` | `30s` | per-request API timeout; `0` for none |
| `--tool-prefix` | none | prefix for every tool name, e.g. `k8s_` |
| `--allow-write[=PATTERN]` | off | register tools that change cluster state; with patterns (repeatable, comma-separated), only for matching contexts |
| `--reveal-secrets` | false | return Secret data instead of redacting it |
| `--log-level` | `info` | `debug`, `info`, `warn`, `error` (logs go to stderr) |

## Development

```sh
make test lint           # unit tests, go vet and golangci-lint
make test-integration    # creates or reuses the kind cluster kubemcp-it
```

## License

[Apache License 2.0](LICENSE)
