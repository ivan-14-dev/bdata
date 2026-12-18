# Security Policy

## Reporting a vulnerability

Please report security issues **privately** — do not open a public issue.

Use GitHub's **private vulnerability reporting** (the *Security* tab →
*Report a vulnerability*) on this repository. Include a description, affected
version/commit, and steps to reproduce. We aim to acknowledge reports within a
few days and will coordinate a fix and disclosure timeline with you.

## Supported versions

BDATA is pre-1.0. Security fixes target the `main` branch and the latest
published wheels. Pin a commit if you need stability.

## Security posture (open core)

- The dashboard server (`serve_dashboard`) is **read-only by default**; writes
  require an explicit switch.
- Optional authentication via a `token`. Prefer the **`X-BDATA-Token` header**
  over the `?token=…` query string — URLs can be stored in browser history,
  proxy logs and server logs.
- The server binds to `127.0.0.1` by default. For any remote or multi-user
  deployment, terminate **HTTPS** in front of it and use a real secret store.
- Connection strings (e.g. PostgreSQL `conninfo`, Redis URLs) may contain
  credentials. Keep project files and configs out of version control, and load
  secrets from the environment or a secret manager rather than hard-coding them.

## Not yet in scope

RBAC, per-project isolation, secret management and audit logging are on the
[roadmap](ROADMAP.md) and are **not** provided by the open core today. Do not
rely on BDATA alone to enforce access control in a shared environment.
