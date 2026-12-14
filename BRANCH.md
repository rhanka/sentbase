# Build: slim the local toolchain image onto a hardened base

## Objective
Rebuild `sentbase-toolchain` from the digest-pinned hardened `ghcr.io/rhanka/base/node-dev` image (apko +
Wolfi, no Python) with Rust, clippy and rustfmt installed from Wolfi packages, so the local build image
weighs a fraction of today's 2.48 GB and is built on the ambient Docker context (`kiri`), not duplicated
across engines.

## Scope / Guardrails
- Scope limited to the toolchain image definition: `Makefile`, `tools/Dockerfile.pins`, one note.
- Make-only workflow; branch work in worktree `tmp/toolchain-slim`.
- Environment changed by the owner: the host now runs everything on the `kiri` Docker context. The
  Makefile follows the **ambient** context; no `TOOLCHAIN_CONTEXT` variable and no `--context` flag.
- Host rules after a crash: at most one Docker build/install at a time, Rust compiles only under
  `flock /home/antoinefa/src/sentbase/tmp/rust-build.lock nice -n 19`, and wait while the 1-minute load
  average is above 24.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `docs/notes/toolchain-image-2026-12-14.md`
  - `admission/evidence/images/**`, `admission/verdicts.json`, `admission/REPORT.md` (BR01-EX2)
  - `tests/admission/register.test.ts` (BR01-EX2)
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`, `Cargo.toml`, `Cargo.lock`
  - `package.json`, `package-lock.json`
  - `.github/workflows/**`, `.githooks/**`
  - `tools/check-image-inputs.mjs`, `tools/admission/**`, `tests/**`
  - `Dockerfile.alpine`, `deploy/**`
  - `LICENSE`, `rules/**`, `plan/**`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile`
  - `tools/Dockerfile.pins`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

### BR01-EX1 — `Makefile` + `tools/Dockerfile.pins`
- **Reason**: the toolchain image has no Dockerfile of its own; it is assembled inline by the `toolchain`
  target, and its base images are pinned in `tools/Dockerfile.pins` (the file Dependabot scans). Replacing
  `rust:bookworm` + `node:26-bookworm` with one hardened base is not possible without editing both.
- **Impact**: `make toolchain` builds a different image under a new tag; `TOOLCHAIN_RUN`/`ADMISSION_RUN`
  drop the `rustup` shim because the Wolfi toolchain has no rustup. Every other target keeps its command
  line. The `rust`, `node`, `musl` and `actionlint` stage names stay in the pins file: `rust`/`node` are
  still required by `tools/check-image-inputs.mjs` and by admission rule 8, `musl`/`actionlint` are used
  unchanged by `poc-musl` and `check-ci`.
- **Rollback**: `git revert` the two commits; the previous image is re-buildable byte-for-byte from the
  pinned `rust:bookworm` + `node:26-bookworm` digests, and the old image stays tagged on the `default`
  engine until it is pruned.

### BR01-EX2 — `admission/evidence/images/**`, `admission/verdicts.json`, `admission/REPORT.md`, `tests/admission/register.test.ts`
- **Reason**: the admission register enumerates every pin of `tools/Dockerfile.pins`; the `nodedev` pin
  added under `BR01-EX1` has no `admission/evidence/images/<digest>.json`, and the committed `verdicts.json`
  and `REPORT.md` are computed from the register. Clearing that drift needs one scan of the new digest, one
  verdict recomputation and the two literals that count `tools/Dockerfile.pins` entries in the register test.
- **Impact**: admission evidence, verdicts and report gain one `toolchain`-scoped subject, and
  `tests/admission/register.test.ts` asserts the new counts of `tools/Dockerfile.pins` entries
  (distinct digests 37 -> 38, pins 4 -> 5) without weakening any assertion. No `tools/admission/**` logic
  changes; the evidence format, the policy, the decisions and the scope of every other subject stay
  unchanged.
- **Rollback**: `git revert` this commit; the register returns to the pre-`nodedev` evidence set, which
  fails `make check-admission-offline` again until the pin is reverted as well.

## Feedback Loop
- subagent/agent: `attention`
  - The admission register counts toolchain pins (`tests/admission/register.test.ts` expects 4 pins and 37
    digests from the committed repo) and admission evidence exists per digest. Adding the `nodedev` pin
    makes 5 pins and 38 digests, and the new digest has no `admission/evidence/images/<digest>.json` yet.
    Both fixes live in `tools/admission/**` and `tests/**`, outside this scope: reported as follow-up in
    the note and in the build report, not done here.
  - Closed in round 2 under `BR01-EX2`: the evidence is scanned, `verdicts.json` and `REPORT.md` are
    recomputed, and the two counting literals are updated. No `tools/admission/**` change was needed.
- conductor/owner: `acknowledge`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/toolchain-slim` and the ambient `kiri` context.
  - [x] Baseline: image size and `make toolchain` / `make lint` / `make test-node` wall times on `kiri`.
  - [x] Declare `BR01-EX1`.
- [x] **Lot 1 — Pin the hardened base**
  - [x] Add `FROM ghcr.io/rhanka/base/node-dev@sha256:c5040c… AS nodedev` to `tools/Dockerfile.pins`.
  - [x] Lot gate: `make check-image-inputs`.
- [x] **Lot 2 — Toolchain image from the hardened base**
  - [x] Build the toolchain `FROM` the `nodedev` pin, install Rust/clippy/rustfmt from Wolfi packages,
    clean the apk cache, keep the ambient Docker context.
  - [x] Drop the `rustup` shim from `TOOLCHAIN_RUN`/`ADMISSION_RUN` (no rustup in the image).
  - [x] Lot gate: `make toolchain`, `python3` absent, `cargo`/`clippy`/`rustfmt` present.
- [x] **Lot 3 — Verification**
  - [x] Bind mounts, `--user uid:gid` and file ownership on the ambient `kiri` context.
  - [x] Gates: `make lint`, `make test`, `make check-no-python`, `make scope-check` (Rust compiles under
    the `flock` prefix).
  - [x] After: image size and `make toolchain` / `make lint` / `make test-node` wall times.
- [x] **Lot 4 — Note & close**
  - [x] `docs/notes/toolchain-image-2026-12-14.md` (English, ≤100 lines).
  - [x] `make clean-target`.
  - [x] Report `.h2a/BUILD-REPORT.md`; no push.
- [x] **Lot 5 — Admission drift closure (round 2)**
  - [x] Declare `BR01-EX2`.
  - [x] `make admission-scan IMAGES=ghcr.io/rhanka/base/node-dev`, then `make admission-verdicts`
    (evidence, verdicts and report kept exactly as produced; no decision, no waiver).
  - [x] Update the two `tools/Dockerfile.pins` counting literals in `tests/admission/register.test.ts`.
  - [x] Report `rust`/`node` pin usage after the toolchain switch (no pin removed).
  - [x] Admission section in the note with the register reasons.
  - [x] Gates: `make test-admission`, `check-admission-offline`, `check-admission`, `lint`,
    `scope-check`, `check-no-python`; commit; `make clean-target`.
  - [x] Report `.h2a/ADMISSION-REPORT-R2.md`.
