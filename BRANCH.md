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
  - `tests/admission/register.test.ts`, `tests/admission/verdicts.test.ts` (BR01-EX2, BR01-EX3)
  - `tools/check-image-inputs.mjs`, `tools/check-image-inputs.test.mjs` (BR01-EX3)
  - `tools/admission/register.ts`, `tools/admission/verdicts.ts` (BR01-EX3)
  - `.github/workflows/ci.yml` (BR01-EX4)
- **Forbidden Paths (must not change in this branch)**:
  - `crates/**`, `Cargo.toml`, `Cargo.lock`
  - `package.json`, `package-lock.json`
  - `.github/workflows/**`, `.githooks/**`
  - `tools/admission/**` (two files lifted by BR01-EX3), `tests/**` (two files lifted by BR01-EX2/EX3)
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

### BR01-EX3 — `tools/check-image-inputs.mjs`, `tools/check-image-inputs.test.mjs`, `tools/admission/register.ts`, `tools/admission/verdicts.ts`, `tests/admission/verdicts.test.ts`
- **Reason**: the review of this branch (`REVIEW-toolchain-wonder.md`) found that both gates followed the
  old bases: `check-image-inputs` required a digest only on `rust`/`node`/`musl`/`actionlint`, so a mutable
  `nodedev` tag would have passed, and admission rule 8 keyed on the `node` stage and repository name, so
  the base the toolchain is now built `FROM` was never checked for its Node major. Neither can be fixed
  where the pins live: both rules are logic in `tools/admission/**` and `tools/check-image-inputs.mjs`, with
  their tests beside them, and those paths are forbidden by default.
- **Impact**: `check-image-inputs` also requires `nodedev` to be digest-pinned, every `TOOLCHAIN_APK`
  package to carry an exact version, and `rust-toolchain.toml` to agree with the installed Rust package; the
  new `make test-image-inputs` runs its six cases. `register.ts` marks the `nodedev` stage and `verdicts.ts`
  derives its Node major from the image's own scan (that base has no Node tag and no `NODE_VERSION`),
  refusing a base with no readable major. The committed `admission/verdicts.json` and `REPORT.md` are
  byte-identical after recomputation: the row keeps its 27 reasons and no decision is added. No policy,
  evidence, scope or subject set changes, and `node:26-bookworm` keeps its own rule 8 behaviour.
- **Rollback**: `git revert` the three commits; `tools/check-image-inputs.mjs`, `tools/admission/*.ts` and
  `tests/admission/*` return to their `main` behaviour, and the `nodedev` base loses its digest and Node
  checks until the rules are restored.

### BR01-EX4 — `.github/workflows/ci.yml`
- **Reason**: the round-2 review found the anonymous pull proven only locally. `make check-base-pull` existed
  but no CI job ran it, and `make check` is deliberately offline (no other gate needs the network), so proving
  it on a clean runner needs one line in the `lint` job — and `.github/workflows/**` is forbidden by default.
- **Impact**: the `lint` job runs `make check-base-pull` before `make lint`, so every CI run repeats the
  pipeline's own read of the public GHCR registry API: an anonymous pull token, then a manifest HEAD. No new
  credential, no new permission (the job keeps `permissions: contents: read` and `persist-credentials: false`),
  no secret, no other job and no other step changes. The target reads only `ghcr.io` with `curl` and writes one
  line; `make check` still touches no network.
- **Rollback**: `git revert` the commit; the `lint` job returns to
  `make lint check-ci check-manifests check-license check-admission-offline scope-check ci-source` and the
  anonymity proof stays a local, on-demand target.

## Feedback Loop
- subagent/agent: `attention`
  - The admission register counts toolchain pins (`tests/admission/register.test.ts` expects 4 pins and 37
    digests from the committed repo) and admission evidence exists per digest. Adding the `nodedev` pin
    makes 5 pins and 38 digests, and the new digest has no `admission/evidence/images/<digest>.json` yet.
    Both fixes live in `tools/admission/**` and `tests/**`, outside this scope: reported as follow-up in
    the note and in the build report, not done here.
  - Closed in round 2 under `BR01-EX2`: the evidence is scanned, `verdicts.json` and `REPORT.md` are
    recomputed, and the two counting literals are updated. No `tools/admission/**` change was needed.
  - Reopened by the round-1 review and closed under `BR01-EX3`: `tools/check-image-inputs.mjs` and the
    rule 8 logic in `tools/admission/**` had to follow the new base, with their tests.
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
- [x] **Lot 6 — Review fixes R1 (`REVIEW-toolchain-wonder.md`, verdict CHANGES)**
  - [x] P1 tag: the tag hashes the whole recipe (base digest, every apk package and version, the recipe
    lines) plus `rust-toolchain.toml`, and the hashed text is the Dockerfile that is piped to the build.
  - [x] P1 reproducibility: `gcc=16.2.0-r5`, `binutils=2.47-r4`, `glibc-dev=2.44-r25` pinned exactly next
    to `rust-1.100=1.100.1-r1`; the note documents the rolling repository, its pruning and the bump
    procedure (which file, how to verify, the hash change) with no mirror.
  - [x] P1 CI pull: `make check-base-pull` proves anonymous GHCR access (token, then manifest HEAD, token
    through stdin); `HTTP 200` recorded in the note, `403`/`404` shown as the failing cases.
  - [x] P2 `check-image-inputs`: `nodedev` must be digest-pinned, every package exact-versioned and
    `rust-toolchain.toml` in agreement; `make test-image-inputs` covers six cases.
  - [x] P2 rule 8: the `nodedev` subject is checked on the Node major of its own scan.
  - [x] P2 wording: "no Python interpreter or package" plus the 11 node-gyp `.py` files, in the note,
    `tools/Dockerfile.pins` and the `Makefile`.
  - [x] P2 `make cargo-audit` (exit 0, 9 allowed warnings) and `make sbom` (no drift) on the exact-pin image.
  - [x] Note extended to the pins, the bump runbook and the anonymity proof (163 lines, above the ≤100 of
    Lot 4: the review asked for the runbook and the proof in the note).
  - [x] Gates: `make toolchain`, `lint`, `test`, `test-admission`, `check-admission-offline`,
    `check-image-inputs`, `test-image-inputs`, `check-base-pull`, `cargo-audit`, `sbom`, `scope-check`,
    `check-no-python`; `make clean-target`; report `.h2a/FIX-R1-REPORT.md`; no push.
- [x] **Lot 7 — Review fixes R2 (`REVIEW-toolchain-wonder-r2.md`, verdict CHANGES)**
  - [x] P1 `make`: `make=4.4.1-r14` pinned in `TOOLCHAIN_APK` — the base ships git, bash and busybox but no
    `make`, and `make vitest` / `make test-workflow` spawn it inside the container
    (`tools/workflow.test.mjs`, `tests/tools/makefile-paths.test.ts`, both in `make check` and CI). Every
    other binary a `TOOLCHAIN_RUN` target or the vitest suites spawn (git, sh, bash, node, npm, cargo, tar,
    find, diff, which, chmod) was checked present in the image.
  - [x] P1 follow-up, found by `make vitest` on the new image: the base's busybox `grep` rejects the
    `--include` the `audit-sentropic-*` targets pass, so Wolfi GNU `grep=3.12-r12` is pinned too.
  - [x] P1 follow-up, found by `make test-workflow` on the new image: Wolfi's GNU make 4.4 also hands
    exported variables to `$(shell ...)`, so a command-line `MSG` ran `$(shell touch …)` at parse time.
    `MSG` is now simply expanded from `$(value MSG)` at the top of the `Makefile`, before any `$(shell ...)`.
  - [x] P2 reproducibility wording: the note and the `Makefile` comment say what is pinned (the six direct
    packages) and that their transitive Wolfi packages resolve at build time, so two builds under one tag
    can differ there.
  - [x] P2 anonymous pull: `make check-base-pull` in the CI `lint` job under `BR01-EX4`; `make check` stays
    offline.
  - [x] P2 note count: the six exact packages, `make` and `grep` in the pins table of the note.
  - [x] Gates: `make toolchain` (new tag `v1-1f5b8f6f8bbbcabb`), `lint`, `vitest`, `test-workflow`, `test`,
    `check`, `check-image-inputs`, `test-image-inputs`, `scope-check`, `check-no-python`, `check-ci`.
  - [x] Report `.h2a/FIX-R2-REPORT.md`; `make clean-target`; no push.
