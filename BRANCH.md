# Fix: opendb-node test parses of NodeConfig leak process env (ODB-RAFT-23)

## Objective
CI of PR #147 failed `config::tests::root_range_peers_use_advertise_addr_for_self`: a test
parses `NodeConfig` without holding `ENV_LOCK`, so `OPENDB_*` variables set by concurrent
env-mutating tests leak into the clap parse. Make every test-only parse of `NodeConfig` in
`opendb-node` hold `ENV_LOCK` and parse with a scrubbed environment, and prove the fix with a
concurrency stress test.

## Scope / Guardrails
- Scope limited to test code in `crates/opendb-node` (`config.rs`, `peer_tls_config.rs`,
  `main.rs`, `health.rs` tests) plus this `BRANCH.md` and the `.h2a/RAFT23-REPORT.md` report.
- Make-only workflow; branch work in worktree `tmp/raft23`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- No production code change: every edit sits inside `#[cfg(test)]` modules.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `crates/opendb-node/src/config.rs` (test module only)
  - `crates/opendb-node/src/peer_tls_config.rs` (test module only)
  - `crates/opendb-node/src/main.rs` (test module only)
  - `crates/opendb-node/src/health.rs` (test module only)
  - `crates/opendb-node/src/pgwire.rs` (test module only — BR23-EX1, review r1)
  - `BRANCH.md`
  - `.h2a/RAFT23-REPORT.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `Cargo.lock`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `docker-compose*.yml`, `Dockerfile*`, `rust-toolchain.toml`, `tools/check-attribution.sh`
  - any non-test (production) code path in `crates/opendb-node/src/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - none declared
- **Exception process**:
  - Declare exception ID `BR23-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- agent note: `harness` CLI is not installed on this host (`command -v harness` fails,
  `@sentropic/harness` absent from the global npm root); `make scope-check` (which bootstraps
  the harness tool through the pinned toolchain image) is run before every commit instead.

### BR23-EX1 — pgwire.rs test module (review r1 P2)
- **Reason**: Gemini Helium review r1 (`.h2a/REVIEW-raft23-helium.md`) found the report's
  `CopyLimits::from_env` claim inaccurate: `pgwire::serve_on` unconditionally calls
  `CopyLimits::from_env()` (pgwire.rs:407) and 14 tests call `pgwire::serve_on` directly,
  reading `OPENDB_COPY_MAX_*` via `std::env::var` without `ENV_LOCK` while config.rs tests
  `set_var`/`remove_var` concurrently. Fix requires touching the pgwire.rs test module.
- **Impact**: test-module-only edit in `crates/opendb-node/src/pgwire.rs`: the 14 direct
  `serve_on(...)` test calls become `serve_on_with_copy_limits(..., CopyLimits::default(), ...)`.
  Production `serve_on` (pgwire.rs:401-408) is untouched and still reads `from_env()`.
  No production code path changes; no new dependency.
- **Rollback**: `git checkout origin/main -- crates/opendb-node/src/pgwire.rs` cleanly
  reverts only BR23-EX1 (pgwire.rs was not modified before commit `1391be9`, so no prior
  test-module state is dropped); the branch remains valid without it, only the review r1
  P2 stays open.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/raft23` on branch `fix/node-config-test-env-race` (equals `origin/main`, clean tree).
  - [x] Confirm scope boundaries; no `BR23-EXn` exception needed (test modules only).
  - [x] Disk floor checked before each compile (stop below 52 GB free on `/`).
- [x] **Lot 1 — Isolated parse helper and conversion of every unlocked test parse**
  - [x] Add `parse_config_isolated` (+ `with_env_lock`) to `config.rs` tests: take `ENV_LOCK`,
    remove every `OPENDB_*` variable, parse, restore.
  - [x] Convert every test parse in `config.rs` that lacks its own env overrides.
  - [x] Convert the test parses in `peer_tls_config.rs` and `main.rs`; hold `ENV_LOCK` around
    the `OPENDB_STATUS_FIXTURES_REGENERATE` read in `health.rs` tests.
  - [x] Add a stress test that mutates `OPENDB_*` under `ENV_LOCK` while other threads parse
    through `parse_config_isolated`, proving no leak.
  - [x] Lot gate: `make lint` + `make test` + `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
- [x] **Lot 2 — Stress proof**
  - [x] Run the opendb-node suite with `--test-threads=16` repeated 20 times (through
    `make test-node`-equivalent cargo invocation inside the pinned toolchain, since the
    Makefile is a forbidden path); record pass/fail counts in `.h2a/RAFT23-REPORT.md`.
    Result: 20/20 runs passed, 353 tests x 20 runs = 7060 test executions, 0 failures.
- [x] **Lot 3 — Final validation**
  - [x] `make check` (passed; intermittent pre-existing opendb-consensus raft timing flakes
    under host load were confirmed on the pristine baseline too — see report)
  - [x] `make scope-check`, `make check-no-python`,
    `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`
  - [x] Commit via `make commit MSG="..."` with `BRANCH.md` ticked; report at
    `.h2a/RAFT23-REPORT.md`; `make clean-target` at the end.
- [x] **Lot 4 — Review r1 fixes (Gemini Helium, `.h2a/REVIEW-raft23-helium.md`)**
  - [x] P1: `try_parse_config_isolated` restores every scrubbed `OPENDB_*` variable even when
    the parse panics — `ScrubbedEnv` drop guard (config.rs test module).
  - [x] P2: poisoned-lock cascade — `with_env_lock` and `with_env_overrides` recover with
    `PoisonError::into_inner` instead of `unwrap`.
  - [x] P2: `with_env_lock` doc comment no longer invites nesting; explicit must-not-nest
    warning (non-reentrant mutex deadlocks).
  - [x] P2: stress test rebuilt with `Barrier` + `AtomicBool` stop flag, mutator holds
    `OPENDB_JOIN=true` across a yield; new `isolated_parse_scrubs_ambient_open_db_env` test
    asserts scrubbing of an ambient variable. Proven by temporarily un-isolating one parse
    (test failed), then reverted.
  - [x] P2: 14 pgwire test `serve_on` calls converted to `serve_on_with_copy_limits(...,
    CopyLimits::default(), ...)` (BR23-EX1) so no test reads `OPENDB_COPY_MAX_*` without
    `ENV_LOCK`; report corrected.
  - [x] P3: report call-site count corrected (35 config.rs + 11 peer_tls_config.rs + 1
    main.rs = 47, not 15).
  - [x] Lot gate: `make lint` (PASS after `make fmt`), `make test` (8 pre-existing
    opendb-consensus raft timing flakes; zero consensus changes in branch), `make check`
    (PASS — full pipeline exit 0, 1111 tests passed, 0 failed), `make scope-check` (OK,
    6 paths), `make check-no-python` (PASS), `make check-attribution
    ATTRIBUTION_RANGE=origin/main..HEAD` (PASS), stress loop 20x `make test-node
    --test-threads=16` (20/20 PASS, 7080 test executions, 0 failures); disk floor checked
    before each compile.
  - [x] Commit via `make commit MSG="..."` with `BRANCH.md` ticked; "Review r1 fixes" section
    appended to `.h2a/RAFT23-REPORT.md`; `make clean-target` at the end.
- [x] **Lot 5 — Review r2 fixes (Gemini Helium, `.h2a/REVIEW-raft23-helium-r2.md`)**
  - [x] P2: `isolated_parse_scrubs_ambient_open_db_env` no longer sets `OPENDB_JOIN` across
    a lock gap. New lock-free inner helper `try_parse_config_isolated_locked` (scrub + parse,
    no lock acquisition); `try_parse_config_isolated` delegates to it under `with_env_lock`.
    The test now runs the whole set / parse / restore sequence inside a single
    `with_env_var("OPENDB_JOIN", "true", ...)`, which holds `ENV_LOCK` throughout and
    restores the previous value through `with_env_overrides`' catch-unwind restore path —
    including on panic (review r2 P2 items 1-3; wording corrected in review r3 P3, the
    outer helper is not a `Drop` guard — the inner scrub is, via `ScrubbedEnv`).
  - [x] P3: stress-test stop condition is now an `AtomicUsize` counter of still-running
    workers (`remaining.fetch_sub(1)` at worker end, mutator loops `while remaining.load()
    > 0`), so the mutator stops only after the LAST worker finishes, not the first.
  - [x] P3: doc inaccuracies fixed — `BRANCH.md` BR23-EX1 rollback note corrected
    (`git checkout origin/main -- crates/opendb-node/src/pgwire.rs` cleanly reverts only
    BR23-EX1; pgwire.rs was untouched before `1391be9`), and the report's line numbers for
    the 9 remaining direct `NodeConfig::try_parse_from` calls updated to the current tree.
  - [x] Lot gate: `make lint` (PASS), stress loop 10x `make test-node` with
    `--test-threads=16` (10/10 PASS, 354 tests per run = 3540 executions, 0 failures; both
    new tests passed every run), `make check` (PASS, exit 0, 1111 tests, 0 failed),
    `make scope-check` (OK, 6 paths), `make check-no-python` (PASS), `make check-attribution
    ATTRIBUTION_RANGE=origin/main..HEAD` (PASS); disk floor (52 GB) checked before each
    compile, never below 84 GB free.
  - [x] Commit via `make commit MSG="..."` with `BRANCH.md` ticked; "Review r2 fixes" section
    appended to `.h2a/RAFT23-REPORT.md`; `make clean-target` at the end.
- [x] **Lot 6 — Review r3 fixes (Gemini Helium, `.h2a/REVIEW-raft23-helium-r3.md`)**
  - [x] P2: stress test can no longer hang on a worker panic. The `remaining` counter is
    decremented from a `DecrementOnDrop` guard bound at the top of the worker closure
    (a panicking worker still counts down), the mutator loop is bounded by a 120 s
    deadline with an `assert_eq!(remaining, 0)` after it, and the worker panic is
    re-raised by `join().expect(...)` — a regression fails the test instead of hanging
    until job timeout.
  - [x] P3: doc wording corrected — `with_env_var`/`with_env_overrides` restore the
    previous value through a catch-unwind restore path, not "on drop" (the true `Drop`
    guard is the inner `ScrubbedEnv`); fixed in `config.rs` (test doc comment) and
    `BRANCH.md` Lot 5 P2 note.
  - [x] Lot gate: `make lint` (PASS), stress loop 5x `make test-node` with
    `--test-threads=16` (5/5 PASS, 354 tests per run = 1770 executions, 0 failures; both
    stress tests passed every run), `make check` (PASS on 3rd attempt, exit 0, all
    suites green; attempts 1-2 hit the pre-existing opendb-consensus raft timing flakes
    — 10 then 3 failures, different tests each run, zero consensus changes in branch),
    `make scope-check` (OK, 6 paths), `make check-attribution
    ATTRIBUTION_RANGE=origin/main..HEAD` (PASS); disk floor (52 GB) checked before each
    compile, never below 78 GB free.
  - [x] Commit via `make commit MSG="..."` with `BRANCH.md` ticked; "Review r3 fixes"
    section appended to `.h2a/RAFT23-REPORT.md`; `make clean-target` at the end.
