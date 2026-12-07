# Feature: Lot 1.0 stage B — live recovery commands and disposable lab proofs

## Objective
Complete stage B of `@sentropic/sentbase-recovery` (`DESIGN-LOT-1.0.r2.md`): add the streaming child-process
channel to `ExecTransport`, wire live execution for `archive once`, `archive run`, `backup run`, and `restore`
end-to-end, implement the disposable local Docker lab (`lab-recovery-up`, scenarios S1–S15 in
`lab-recovery-prove`, timed drill S10 in `lab-recovery-drill`), produce receipts R1/R2, and update
`docs/recovery/ASSUMPTIONS.md` and `docs/recovery/RUNBOOK.md`.

## Scope / Guardrails
- Scope limited to `packages/sentbase-recovery/**`, `tools/recovery-lab/**`, `tests/recovery-lab/**`,
  `docs/recovery/**`, `BRANCH.md`, and the bounded `Makefile` exception `BR15-EX1`.
- Make-only workflow; branch work in worktree `tmp/lot10b` on `feat/lot-1.0b-recovery-lab`.
- Commits via `make commit MSG="..."` after explicit `git add`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Never read `.env`, `~/.kube`, or `~/.ssh`; never touch a real cluster or kube context; local disposable
  Docker lab only (`lab-recovery-down` always run on exit/failure).
- Licence policy D-A (MIT, Apache-2.0, BSD, ISC, CC0, PostgreSQL, Zlib, CDLA-Permissive-2.0); fail closed.
- Machine constraints: tests with at most 2 workers; `SIZE_GB=1` drill; stop if free disk drops under 50 GB;
  `TMPDIR=/home/antoinefa/src/sentbase/tmp/lot10b/.h2a/tmp`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `packages/sentbase-recovery/**`
  - `tools/recovery-lab/**`
  - `tests/recovery-lab/**`
  - `docs/recovery/**`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Cargo.toml`
  - `Cargo.lock`
  - `crates/**`
  - `Dockerfile*`
  - `docker-compose*.yml`
  - `rust-toolchain.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `tools/cnpg-lab/**`
  - `packages/sentbase-cloudnative/**`
  - `LICENSE`
  - `rules/**`
  - `plan/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- `BR15-EX1` — conditional path `Makefile`, bounded to `lab-recovery-*` recipes and optional `MAXWORKERS`
  forwarding on `test-recovery`/`vitest`.
  - Reason: `lab-recovery-up`, `lab-recovery-down`, `lab-recovery-prove`, and `lab-recovery-drill` currently
    invoke `$(TOOLCHAIN_RUN)` (inside a Docker container with neither `docker` CLI nor `/var/run/docker.sock`),
    whereas design §9 specifies driving local Docker from the host Node runtime with no runner container and no
    mounted docker socket. Adding optional `$(if $(MAXWORKERS),-- --maxWorkers=$(MAXWORKERS),)` to
    `test-recovery` and `vitest` enforces the ≤2-worker machine constraint through `make` without changing
    default behaviour when `MAXWORKERS` is unset.
  - Impact: `lab-recovery-up`, `lab-recovery-down`, `lab-recovery-prove`, and `lab-recovery-drill` execute
    `node --import tsx tools/recovery-lab/...` on the host after `npm-ci` (preserving `lab-recovery-pin` inside
    the toolchain or host); `test-recovery` and `vitest` forward `--maxWorkers=$(MAXWORKERS)` only when
    `MAXWORKERS` is set. No other target changes.
  - Rollback: revert the `Makefile` hunk to the stage-A lines; no other target depends on the lab targets.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & scope**
  - [x] Confirm worktree `tmp/lot10b` on `feat/lot-1.0b-recovery-lab` and install hooks (`make hooks`).
  - [x] Write `BRANCH.md` with scope boundaries and `BR15-EX1` exception.
  - [x] Confirm `make scope-check` passes and commit `BRANCH.md`.
- [x] **Lot 1 — Streaming `ExecTransport` channel**
  - [x] Add `SpawnImpl` / `defaultSpawn` in `src/exec.ts` and `ExecTransport.spawn()` / `ExecTransport.openSession()` in `src/transport.ts`, tests first.
  - [x] Verify unit tests with `make test-recovery MAXWORKERS=2`.
- [x] **Lot 2 — Live `archive once` and `archive run`**
  - [x] Implement live archiver (`src/archive-run.ts`) with long-lived `psql` advisory lock session, fence check on start and every pass, spool listing/ordering/size check/zstd+sbenc1/s5cmd upload/confirmation/`rm`, and heartbeat emission, tests first.
  - [x] Wire `archive once` and `archive run` in `src/commands.ts`.
- [x] **Lot 3 — Live `backup run`**
  - [x] Implement live base backup (`src/backup-run.ts`) with advisory lock session, fence check, streaming `pg_basebackup` through `TarReader`, 64 MiB part slicing/compression/encryption/upload, WAL-range wait on required targets, and `backup.json` + `backup.json.sbenc` completion pair, tests first.
  - [x] Wire `backup run` in `src/commands.ts`.
- [x] **Lot 4 — Live `restore` end-to-end**
  - [x] Implement live restore (`src/restore-live.ts`) with target validation, base resolution and authentication, contiguity + `--allow-earlier`, disk preflight, part streaming into `tar -xf -`, `pg_verifybackup -n`, WAL staging, `postgresql.auto.conf` managed block, `pg_ctl` replay with pause/resume, widen-and-retry, end-of-WAL classification, `latest`, write probe + tenant checks, permanent `auto.conf`, `pg_ctl -m fast stop`, and receipt emission, tests first.
  - [x] Wire `restore` in `src/commands.ts`, update `cli.ts` usage.
- [x] **Lot 5 — Disposable local Docker lab & scenario suite (S1–S15, S10 drill)**
  - [x] Update `Makefile` lab targets under `BR15-EX1`.
  - [x] Implement `tools/recovery-lab/lab.ts` (`up` / `down` with pinned `postgres:16-alpine` and two `versitygw` instances, IAM writer/reader/pruner accounts and bucket policies, primary init).
  - [x] Implement S1–S9, S11–S15 in `tools/recovery-lab/prove.ts` and S10 in `tools/recovery-lab/drill.ts` + unit tests in `tests/recovery-lab/`.
- [x] **Lot 6 — Live lab proof, timed drill, and docs**
  - [x] Run `make lab-recovery-pin`, `make lab-recovery-up`, `make lab-recovery-prove`, `make lab-recovery-drill SIZE_GB=1`, fix any failures, and run `make lab-recovery-down`. Evidence: `R1-summary.json` lists all 14 scenarios (S1–S9, S11–S15) passed with none failed; `R2-drill.json` verdict pass at `SIZE_GB=1` (phase 141821 ms vs 120 min RTO).
  - [x] Record observed assumptions U1–U5 in `docs/recovery/ASSUMPTIONS.md` and update `docs/recovery/RUNBOOK.md` for stage B. Evidence: `ASSUMPTIONS.md` has a lab-verified U1–U5 section citing scenario ids and receipt fields (U6–U8 plus session-token/versioning remainders stay unverified); `RUNBOOK.md` documents the wired stage-B commands, lab targets, receipt paths, and the 1 GB drill timings.
- [x] **Lot 7 — Cross review fixes (REVIEW-MUSE-PR56, design DESIGN-LOT-1.0.r2)**
  - [x] P0-1 gap-truncated restore receipted as `earlier` with the requested target and the missing segment (`receipt.ts`, `restore-live.ts`, `restore-live.test.ts`, `prove.ts` S2).
  - [x] P0-2 replay budget from the profile RTO with `--replay-timeout-minutes`, `pg_ctl -t`, unknown-state probe and no orphan postmaster (`restore-live.ts`, `cli.ts`, `commands.ts`, `restore-live.test.ts`, `commands.test.ts`, `cli.test.ts`).
  - [x] P1-1 contiguity only through the window end for instant targets (`restore-live.ts`, `restore-live.test.ts`, `prove.ts` S2 variant).
  - [x] P1-2 backup overwrite guards: id-prefix `ls` with regeneration, per-part and per-record `decideUpload` (`backup-run.ts`, `backup-run.test.ts`).
  - [x] P1-3 sbenc1 without a usable public key refused with exit 3 before lock/upload (`archive-run.ts`, `backup-run.ts`, `commands.ts` init).
  - [x] P1-4 per-phase rates from moved bytes, drill receipt from the receipt, ciphertext link rate (`receipt.ts`, `restore-live.ts`, `drill.ts`, `RUNBOOK.md`, `receipt.test.ts`, `drill.test.ts`).
  - [x] P1-5 runbook activation order: archiver before the first backup (`RUNBOOK.md`).
  - [x] P1-6 confirmed `pg_ctl -m fast -t <budget> stop` before any receipt or datadir reuse (`restore-live.ts`, `restore-live.test.ts`).
  - [x] P1-7 `postgres.log` truncated before every `startPg` (`restore-live.ts`, `restore-live.test.ts`).
  - [x] P2-6 runner failures end with the documented exit code and a JSON error line, releasing lock/child processes with no unhandled rejection; background archiver result recorded in prove (archive-run.ts, backup-run.ts, prove.ts; FIX-PR56-report S4 follow-up).
  - [ ] P2-1..P2-5, P2-7..P2-10 deferred (doc/lab follow-ups needing a lab re-run; see FIX-PR56 report).
- [x] **Lot N — Final validation**
  - [x] `make lint`, `make test`, `make vitest`, `make check-ts`, `make check-no-python`, `make scope-check`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`. Evidence: all PASS on 2026-12-07 (vitest 66 files / 1179 tests, attribution 11 commits).
  - [x] Confirm `make lab-recovery-down` ran and free disk ≥ 50 GB. Evidence: down rc=0 after prove and drill; 89 GB free.
  - [x] Write concise report to `/home/antoinefa/src/sentbase/tmp/dossiers/wave1/BUILD-LOT10B-report.md`.
