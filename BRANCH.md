# Chore: repin the toolchain base to node-dev 26.15.0 (2026-12-14 security rollout)

## Objective
Move the toolchain base of `tools/Dockerfile.pins` (stage `nodedev`) from
`ghcr.io/rhanka/base/node-dev@sha256:c5040cd5…5b51` (Node 26.13.1) to the digest the
`rhanka/base-images` rollout `2026-12-14` published,
`ghcr.io/rhanka/base/node-dev@sha256:11975b72…62f2dd` (lockSha256 `79a10617…a0249`, Node 26.15.0
security release, npm on tar 8, node-gyp `gyp/` removed), regenerate the admission evidence
and verdict for that digest, and re-prove the size, the anonymous pull and the gates.

## Scope / Guardrails
- Scope limited to the toolchain base pin, the admission register it feeds, and the note that records
  the inputs.
- Make-only workflow (`nice -n 19 make …`); branch work in worktree `tmp/tcrepin`.
- Heavy Docker jobs one at a time behind the `kiri` fleet lock; `DOCKER_CONTEXT=kiri`,
  `BUILDX_BUILDER` unset.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `tools/Dockerfile.pins`
  - `admission/**`
  - `docs/notes/toolchain-image-2026-12-14.md`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Dockerfile.alpine`
  - `rust-toolchain.toml`
  - `Cargo.toml`
  - `Cargo.lock`
  - `package.json`
  - `package-lock.json`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
  - `crates/**`
  - `packages/**`
  - `tests/**`
  - `tools/admission/**`
  - `tools/check-image-inputs.mjs`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile` (`TOOLCHAIN_APK` is where the six Wolfi package pins live; a repin there needs `BR01-EX1`)
- **Exception process**:
  - Declare exception ID `BR01-EX1` in `## Feedback Loop` before touching `Makefile`.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`
- `BR01-EX1` (Makefile `TOOLCHAIN_APK`): **not opened**. All six pinned Wolfi versions
  (`rust-1.100=1.100.1-r1`, `gcc=16.2.0-r5`, `binutils=2.47-r4`, `glibc-dev=2.44-r25`,
  `make=4.4.1-r14`, `grep=3.12-r12`) still resolve on the new base's Wolfi index
  (`apk add --simulate` clean, no downgrade), so the base bump does not move a package pin and the
  Makefile stays untouched. Should the index prune one of them, the bump is a `Makefile` edit declared
  as `BR01-EX1` (reason: the pinned version is gone; impact: tag changes by construction; rollback:
  revert the commit, the old digest and old tag still build).
- Node-dev verdict is **blocked** on the new digest as it was on the old one; it is recorded as-is, is
  not inside `policy.gatedScopes`, and this branch opens no waiver.
- `deferred`: `harness check branch` is unavailable in this sandbox — the host CLI
  (`~/.npm-global/bin/harness`) is a dangling symlink. The equivalent checks ran instead: worktree
  `tmp/tcrepin`, branch `chore/toolchain-repin-node-dev` from `origin/main`, and `make scope-check`
  (which uses the repo-pinned `@sentropic/harness@0.4.0` installed by `make harness-tool`).

## Plan / Todo (lot-based)
- [ ] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/tcrepin`, branch `chore/toolchain-repin-node-dev`, `harness check branch`
    (`deferred`, see Feedback Loop).
  - [x] Record the baseline: `make toolchain` on the old pin, its tag, `docker image inspect .Size`,
    the `docker images` SIZE and the version probe.
  - [x] Probe the new base's Wolfi index for the six pinned packages; decide the repin or the keep.
    `apk add --simulate` on `11975b72…62f2dd` installs all six at their pinned versions
    (`rust-1.100 1.100.1-r1`, `gcc 16.2.0-r5`, `binutils 2.47-r4`, `glibc-2.44-dev 2.44-r25`,
    `make 4.4.1-r14`, `grep 3.12-r12`), 21 direct-plus-transitive packages, 1 215 MiB in 75 packages,
    no downgrade: the six pins stay.
- [x] **Lot 1 — Repin and rebuild**
  - [x] `tools/Dockerfile.pins`: `nodedev` digest `c5040cd5…5b51` → `11975b72…62f2dd`, comment updated
    to Node 26.15.0 and to the gyp `gyp/` removal (one `.py` file left: libstdc++'s gdb.py).
  - [x] `make toolchain` on the new digest; record the new tag, `.Size`, `docker images` SIZE and the
    version probe (`node -v`, `npm -v`, `rustc -V`, `gcc`, `make`, `grep`, `apk list -I` count).
    Tag `sentbase-toolchain:v1-a01e17675fb50ef1`, 437 395 689 B (437 MB) against 434 995 807 B
    (435 MB) on the old pin; node 26.15.0, npm 11.21.3, rustc/cargo 1.100.1, gcc 16.2.0-r5,
    GNU make 4.4.1, grep 3.12, apk-tools 2.14.13, 75 installed packages (base 54).
  - [x] Lot gate: `make check-image-inputs` + `make test-image-inputs` (green).
- [x] **Lot 2 — Admission for the new digest**
  - [x] `make admission-scan IMAGES=…node-dev…` for `11975b72…62f2dd` (new evidence, 54 apk packages,
    `os-release` wolfi/20230201, empty `python` block).
  - [x] Drop `admission/evidence/images/c5040cd5…5b51.json`, which the unchanged pin set no longer
    covers (`orphan-evidence` drift otherwise).
  - [x] `make admission-verdicts`; the `toolchain` row verdict stays **blocked**, recorded as-is
    (27 reasons: 22 copyleft, 5 licence-not-allowed; `python-present` gone, `glibc-2.44-iconv-common`
    new). Register: 419 subjects, 51 blocked, 356 conforming, 12 exception-received.
  - [x] Lot gate: `make check-admission` + `make check-admission-offline` (green).
- [x] **Lot 3 — Gates, one at a time**
  - [x] `make check-base-pull` (anonymous pull of the new digest: `HTTP 200`).
  - [x] `make lint`, then `make test`, then `make check-ts`, then `make vitest` (26 s, 62 s with 792 cargo
    tests, 4 s, 78 s with 83 files / 1 526 tests; all exit 0).
  - [x] `make check` (full pipeline, 41 s), then `make scope-check`, then `make check-no-python`
    (all exit 0).
  - [x] `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD` (exit 0).
- [ ] **Lot 4 — Note, report, close**
  - [ ] `docs/notes/toolchain-image-2026-12-14.md`: base row, Node/npm versions, size before/after,
    admission numbers, and the record of why the six package pins did not move.
  - [ ] `.h2a/TCREPIN-REPORT.md`, then `make clean-target`.
  - [ ] PR body = this `BRANCH.md`; remove `BRANCH.md` in the last commit before merge.
