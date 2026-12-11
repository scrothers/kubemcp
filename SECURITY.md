# Security

## Reporting a vulnerability

Report vulnerabilities privately through GitHub's
[private vulnerability reporting](https://github.com/scrothers/kubemcp/security/advisories/new),
not in a public issue. Include the kubemcp version (`kubemcp --version`), the
flags it ran with, and steps to reproduce. You'll get a reply within a week.

Only the latest release gets fixes.

## Security model

kubemcp acts with your kubeconfig credentials, so it is built to hand an agent
no more than you configure:

- **Local only.** It serves MCP over stdio to the process that launched it and
  opens no network listener of its own. `port_forward` binds `127.0.0.1` only.
- **Read-only by default.** Tools that change cluster state exist only with
  `--allow-write`, and its patterns limit them to matching contexts. Dry runs
  are allowed everywhere because they persist nothing.
- **RBAC is the real boundary.** Every request is made as your kubeconfig user;
  kubemcp never escalates. Use a kubeconfig whose user has only the access you
  want an agent to have.
- **Preflight and confirmation.** Every write that changes API objects is
  checked with a SelfSubjectAccessReview and a server-side dry run, then waits
  for confirmation. Clients that support MCP elicitation ask you directly. With
  other clients the agent passes `confirm: true` after showing you the report,
  so there the confirmation depends on the agent.
- **Secrets are redacted** in every output unless you pass `--reveal-secrets`.
  The change timeline reads Secrets as metadata only, and its subscription
  doesn't watch them.

In scope: anything that lets kubemcp output Secret data without
`--reveal-secrets`, write to a context `--allow-write` leaves read-only, skip
the elicitation prompt on a client that supports it, or reach beyond the
kubeconfig's own permissions.

Out of scope:

- What an agent does with access you granted. With write access an agent can
  read Secrets other ways, for example by mounting one in a pod and running
  `exec`.
- `exec`, `cp` and `port_forward`, which act as your user and aren't
  preflighted (see the README).
- Confirming a guess. With patch rights on a Secret, `diff` and dry runs
  report whether a value would change, which can confirm a guessed value but
  can't reveal an unknown one.
