# sentbase

An MIT-licensed, self-deployable data platform: a Supabase-equivalent built step by step, ending with its own
database engine and no dependency on Supabase or PostgreSQL.

- **License:** MIT, for everything in this repository. No open-core, no dual licensing, no paid edition — never
  any license sold.
- **Engine:** the Rust engine under `crates/` (formerly the `opendb` repository, imported with its history). It
  speaks the PostgreSQL wire protocol for compatibility only.
- **Trajectory:** staged. The first distributions run on PostgreSQL behind the sentropic auth overlay; Supabase-like
  components are then replaced by MIT equivalents; the engine replaces PostgreSQL per tenant once it passes its
  parity, security and recovery gates.

## Status

Early. The harness (rules, scope control, commit discipline, CI) is being adopted; see `BRANCH.md` while a branch
is open, and `docs/roadmap/` for the engine roadmap.

## Working on this repository

Read `AGENTS.md` and `rules/MASTER.md` first. All commands go through `make` (`make help`). After cloning, run
`make hooks` once. Commits never carry AI/agent attribution.

## Make variables

Variables are set in the environment or on the command line (`make <target> VAR=value`). No target default is a
path from one developer's machine.

- `SENTROPIC_ROOT` — required by the `audit-sentropic-*` targets only (`audit-sentropic-tables`,
  `audit-sentropic-types`, `audit-sentropic-verbs`, `audit-sentropic-grep`). It must point at a checkout of the
  sentropic API repository. It has no default; when it is unset, is not a directory, or does not contain the
  files the target reads (`src/db/schema.ts`, `drizzle/*.sql`, `src/`) the target stops with an explicit message
  naming the problem. Example: `make audit-sentropic-tables SENTROPIC_ROOT=/path/to/sentropic/api`.
- `ENV` — environment name used in default image and container names (default: `test-harness-adopt`).
- `IMAGE_TAG` — runtime image tag (default: `opendb-node:$(ENV)`).
- `OPENDB_PGWIRE_PORT` / `OPENDB_HEALTH_PORT` — loopback ports for `make db-up` (defaults: `25432` / `28080`).
- `MAXWORKERS` — worker count forwarded by `make vitest` and related test targets (no default).
- `SCOPE_RANGE` — branch range checked by `make scope-check` (default: `main...HEAD`).
- `ATTRIBUTION_RANGE` — commit range scanned by `make check-attribution` (default: `HEAD`).
- `PATTERN` — required by `make audit-sentropic-grep`.
- `SQL` — required by `make db-query`.
