# feat: bind the recovery runner to admitted binaries, in a sentbase image pinned by digest

## Objective
Two stacked branches, delivered as one PR.

1. Make `packages/sentbase-recovery` execute exactly the `s5cmd` and `kubectl` bytes whose SHA-256 is pinned
   for the running platform, instead of whatever a name lookup finds, and refuse to run when nothing pins the
   binary it is about to execute (`feat/recovery-binary-binding`).
2. Give the recovery runner an image sentbase builds itself: a digest-pinned image carrying Node 26, the
   recovery CLI, `s5cmd` and `kubectl`, so a tenant pins nothing and the runner needs no network at start-up.
   The admission register gains each baked binary's executable digest, so the image build and the runner's
   binary binding read one source of truth (`feat/recovery-runner-image`).

## Scope / Guardrails
- Scope covers: the recovery package (binding, transport, S3 client, commands, config, doctor), its tests and
  docs, the recovery lab tooling, the new runner Dockerfile, the Make targets that build and test it, the
  binary register (`tools/admission/**`), the admission register data (`admission/**`) and `BRANCH.md`.
- Make-only workflow (`nice -n 19 make …`); branch work in worktree `tmp/runimg2`, branch
  `feat/recovery-runner-image-v2`, cut from `origin/main` (which contains the merged PR #63 with its
  review rounds 3-5). This is a port of `feat/recovery-binary-binding` + `feat/recovery-runner-image`
  onto that base: the intent of the former diff is applied to the current files, merging rather than
  overwriting, so main's later admission guarantees are kept alongside every addition below. The review
  history (rounds 1 and the lots that supersede earlier ones) is kept verbatim.
- Commits via `make commit`; no AI/agent attribution (hook + CI). `git add <explicit files>` only.
- Zero Python, in the image too. All new text in English. Nothing is pushed from this worktree.
- Never edits `.track`; the conductor is the single writer.
- No dependency outside MIT or an MIT-compatible permissive licence; licences are recorded below.
- The image is built from digest-pinned bases and downloads its two binaries from their pinned release URLs
  with a SHA-256 check at build time. No other network call is made, at build or at run time.

## Design

### Owner decision this branch pair realises
Owner decision 2026-12-08, verbatim: "Image sentbase dédiée (Recommandé)". A sentbase runner image, pinned by
digest and admitted by the same gate as every other image, carries the recovery tool, `s5cmd` and `kubectl`;
no network at start-up, nothing for the tenant to pin. The conductor added the consequence: the register gains
each binary's executable digest so the image build and the runtime binding share one source.

### Where the runner gets `s5cmd` and `kubectl`
- **Production.** The runner is the tenant pod rendered by `renderDeployment` (`src/render.ts`), running the
  sentbase recovery runner image named by digest in the configuration (`runnerImage`; `runnerImageFor` refuses
  the render without a digest-pinned reference — review round 3). That pod then binds the two binaries the
  image bakes (`/usr/local/bin/s5cmd`, `/usr/local/bin/kubectl`) against the digest list baked beside them.
- **Reference deployment.** `Dockerfile.alpine` installs both at build time by copying them from pinned stages.
- **Lab.** `tools/recovery-lab/lab.ts` downloads the `s5cmd` release archive of `versions.json`, checks the
  archive's SHA-256, extracts into `tmp/recovery-lab/bin`, and `labResolver()` (`common.ts`) binds that file by
  its executable digest while resolving `docker` from `PATH` and pinning the digest it finds there.
- **So: the runner never downloads. It executes a binary the image (or the lab) already put on disk.** That is
  where the pin must bind: hashing the configured file before every execution.

### Two modes, and only two (review round 1, P0)
The binding has exactly two modes. The mode is part of the resolver's construction, so it cannot change
between a check and a spawn.

- **`image` — the default in production, and the only mode inside the runner image.** Pins come *only* from the
  manifest the image baked, at a fixed absolute path
  (`/usr/local/lib/sentbase-recovery/baked-digests.json`). Config pins, the cwd-relative register and `PATH`
  are ignored: not "lower priority", ignored. The manifest must list exactly `s5cmd` and `kubectl`, each with
  a canonical absolute path and the running platform (`runningPlatform()`; injection only in tests). A
  missing, incomplete, malformed or foreign-platform manifest is a terminal `BinaryBindingError`. A runner in
  this mode is a runner from the image it names: nothing a tenant writes can re-point it.
- **`lab` — explicit, and named in the docs.** `--lab` on the command line or `SENTBASE_RECOVERY_MODE=lab` in
  the environment (`parseMode`). It is the only mode that accepts config pins, the `docker` client baseline and
  a register file. Its pins come from the config block, then the register; `docker` may be pinned by the digest
  of the binary found on `PATH`, which is a local baseline and not an admission provenance (documented in
  `RUNBOOK.md` §2 and `ASSUMPTIONS.md` U9).
- `doctor` reports the mode as a level-0 `binary-mode` finding, so an operator reads which contract applies.

### TOCTOU: what makes the hash bind the bytes (review round 1, P0)
Hashing a pathname and executing it afterwards is not enough: the file, or a directory above it, may be
replaced in between. The fix is a precondition on the storage, checked in `image` mode before each execution:

1. **The running uid is not 0.** A root runner can rewrite anything the preconditions below protect.
2. **The binary and every parent directory up to `/`** are owned by uid 0 and are not writable by group or by
   other. `/` is asked for the group and other bits plus the read-only mount of rule 3, and **not** for its
   owner-write bit: the storage driver materialises a container's root directory at run time and discards a
   `chmod 0555 /` (verified on this host: `RUN chmod 0555 /` produces a running container whose `/` is 0755), so
   no image can state it, and the read-only mount is what makes `/` unwritable by its owner in a container. Every
   other directory on the chain keeps the owner-write rule, and the build states their modes (Dockerfile).
3. **The mount containing the binary is read-only**, as `/proc/self/mountinfo` records the longest mount point
   that contains the resolved path (the kernel's own `ro` flag, with the container runtime's overlay upper
   layer counted as writable). **This is why `--read-only` is a requirement of the deployment, not an option**:
   without it the runner refuses both binaries. `render.ts` already sets `readOnlyRootFilesystem: true` for the
   recovery container, so the rendered manifest carries it; the image test runs every container with
   `--read-only` for the same reason, and a deployment that drops the field is refused, not degraded.

Then the file is hashed **before every spawn** — no metadata-only cache in this mode. A failed precondition is a
terminal `BinaryBindingError` naming the path and the rule it broke. The guarantee is stated for what it is:
execution binds because the running user cannot modify root-owned files on a read-only mount, so the bytes that
were hashed are the bytes the kernel execs. `lab` mode keeps the hash-before-spawn check and states in the docs
that the immutability guarantee does not hold there (a lab runs as a normal user on a writable checkout).

### The binding rule
`src/binding.ts`, one `BinaryBinding` per binary name, shared by `S3Client`, `ExecTransport` and `doctor`:

1. **Binding is mandatory.** There is no unbound execution path for `s5cmd` and `kubectl` in the exported APIs
   of `s3.ts`, `transport.ts` and `commands.ts`: `S3Client` requires a binding for `s5cmd`, `ExecTransport`
   requires one for a non-`docker` transport, and every command builds its bindings before it touches the
   container or the bucket. A refused binding skips every operation that needs that binary — no
   `makeTransport`, no `probeExecUser`, no S3 probe — with zero child processes, which the tests assert.
2. The binding resolves the path (`realpath`, absolute, regular file, execute bit), hashes it in 1 MiB chunks
   (never `readFile`) and compares the digest with the pin in constant time. Anything but equality refuses,
   naming the binary, the resolved path and both digests.
3. A missing pin refuses before any hashing, and names the pin source the mode allows.
4. An integrity failure is a `BinaryBindingError` carrying `kind: "integrity"`, and it is **terminal**: it
   propagates through `doctor`, `verify`, the archive retries and the restore/backup cleanup paths instead of
   being logged as an ordinary target failure and retried.
5. Nothing is ever written, copied or downloaded by the binding.

### The one source of truth for the digests
`tools/admission/binaries.json` carries, per entry, `executableSha256`: the digest of the file the runner
executes (`672299fea8941281702bd52a4e51c330a4e39c1540f4bdfc3b4e737823ac2878` for `s5cmd` v2.3.0's `s5cmd`,
`9a1b55af2795b25dd288dbef62387db9b5530087ab918d28c6ad067f2e3cb07c` for `kubectl` v1.37.3, which is also its
artefact digest because `kubectl` ships bare). `tools/admission/pins.ts` normalizes both digests (strips a
`sha256:` prefix, lower-cases) before it compares them, and requires equality for a bare executable and
inequality for an archive, so the two fields cannot silently mean the same thing.

The `s5cmd` executable digest is **derived from the verified archive** at pin time, not assumed from a
published per-file list: `tools/admission/binary-pins.ts` documents that `s5cmd`'s `s5cmd_checksums.txt`
covers the archive it names, and that a publisher's per-file checksum is not a precondition of the register.

### Image build (review round 1, P0/P1)
- The **validated register is copied into the build context** and the Dockerfile reads its downloads and its
  baked digests from it. Build args carry only the context path: a build outside the prescribed Make workflow
  can no longer disagree with the committed register, because the register *is* the input.
- **An isolated download stage** fetches the two release URLs (`ADD`, the only network access), checks each
  against the register's `sha256` with a strict `sha256sum -c`, checks the extracted `s5cmd` against
  `executableSha256` **before** the archive is trusted as an executable source (archive first, executable
  second), and hands only the verified files to the final stage. Nothing is downloaded into the runtime stage.
- The **final stage** has an explicit CA bundle (`ca-certificates` copied from the pinned Node image, plus
  `SSL_CERT_FILE`) and an explicit `HOME` for uid 1000, so HTTPS to an S3 endpoint and a home-relative tool
  cache both work; the image test proves HTTPS connectivity from inside the image.
- `tools/admission/runner-image-inputs.ts` validates the Dockerfile's **real instruction structure**: that an
  `ADD`/`RUN` instruction (not a comment or a stray string) names each registered URL, that the URL's version,
  platform and release scope match the register entry, and that the copy of the register in the build context is
  byte-identical to the committed one.

### The digest manifest the image bakes
A tenant image ships no `tools/admission/binaries.json`, so a runner inside it cannot read the register at run
time. The image bakes `/usr/local/lib/sentbase-recovery/baked-digests.json`,
`{ "<name>": { "sha256", "path" } }`, generated by the Dockerfile runtime stage during the build from the
register copy it received (review round 3: no pre-generated manifest travels in the context), with the declared
`SENTBASE_RUNNER_PLATFORM` build argument checked against the register platform and both digests re-checked
with `sha256sum -c` against the installed files in the same stage, so a mismatch fails the build. The same
document is written by `make runner-image-inputs --digests` from the committed register after the build, and
`make runner-image-test` proves the baked manifest equals it, so the manifest states what is in the image, not
what a build argument said.

### Image test (review round 1, P1)
`tools/recovery-image-test.sh` starts **containers from the exact image ID** it inspected — it refuses an ID
whose `docker image inspect` does not return the same ID — keeps the **default production configuration** (no
`binaries` block, no override, no manifest override), and tampers with the installed binaries themselves, for
**both** binaries. It asserts the expected digest (from the register), the actual digest (read on the host and
inside the container) and the pin inside the refusal separately, checks the real exit status of every command
it runs (no `|| true` swallowing), and proves that a refused binary never runs (below).

How the tamper is installed, and `tests/recovery-image/image-test.test.ts` holds the script to it:

- **A derived image committed from a container created from the exact inspected ID replaces each installed
  binary.** A bare image ID in a Dockerfile `FROM` is resolved by the builder as a registry name and fails
  (confirmed on this host), so the tamper is installed in a container started from the verified ID itself,
  made root-owned mode 0555 there, and committed back to an image whose printed ID is what every later step
  runs; the tampering container is removed before the commit is used, and the derived image is removed after
  its assertions. The baked manifest is left untouched: it still pins
  the register digests at the canonical paths. A tampered copy on any scratch mount cannot stand in for this:
  image mode first refuses a file that is not executable, not root-owned, writable by anyone, or on a writable
  mount — all confirmed in earlier attempts — so such a copy is refused before the hash and proves nothing
  about the pin. Installed root-owned at mode 0555 under `--read-only`, the tampered files pass every
  precondition with the image's own probe (no injected stand-in) and only their digest is wrong.
- **The refusal is the digest mismatch, read where an operator reads it.** Production `doctor` in the derived
  container, under the default config, must exit 3 and report each binary by name at its installed path with
  `digest sha256:<actual> does not match the pinned sha256:<pin>` — both digests, actual and expected pin.
- **A refused binary never runs, proved in the container that could have spawned it.** The tampered files are
  executable scripts that write `/tmp/ran-s5cmd` / `/tmp/ran-kubectl` if run; the same container that ran
  `doctor` checks for those markers and exits 9 — distinct from every status `doctor` returns — if either
  exists. An assertion from a later container could never observe a marker written to this container's `tmpfs`.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)** — the union of both branches:
  - `packages/sentbase-recovery/src/**`
  - `packages/sentbase-recovery/bin/**` (BR19-EX4 only)
  - `packages/sentbase-recovery/test/**`
  - `tests/recovery-lab/**`
  - `tests/admission/**`
  - `tests/recovery-image/**`
  - `tools/recovery-lab/**`
  - `tools/admission/**`
  - `tools/recovery-image-test.sh`
  - `admission/**`
  - `docs/recovery/**`
  - `Dockerfile.recovery-runner`
  - `Makefile` (BR19-EX2 only)
  - `BRANCH.md`
- **Forbidden Paths (must not change in either branch)**:
  - `Cargo.toml`
  - `rust-toolchain.toml`
  - `docker-compose*.yml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `tools/check-attribution.sh`
  - `LICENSE`
  - `.track/**`
  - `Dockerfile`, `Dockerfile.alpine`, `deploy/docker/**`
  - `harness.profile.json`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Dockerfile.recovery-runner` — new file, BR19-EX1.
  - `Makefile` — the build and test targets of the new image, BR19-EX2.
  - `tools/admission/**` and `admission/**` — the binary register and the image's register row, BR19-EX3.
- **Exception process**:
  - Declare exception ID (`BR03-EXn` for the binding branch, `BR19-EXn` for the image branch) in
    `## Feedback Loop` before touching any conditional/forbidden path, with reason, impact and rollback.

## Feedback Loop
- subagent/agent: none.
- conductor/owner: the image admission verdict is reported, never excepted (see Lot 5). The owner answer of
  2026-12-08 is recorded below and drives the whole design.

### BR19-EX1 — `Dockerfile.recovery-runner` is new
- **Reason**: the owner decision of 2026-12-08 is a sentbase-built runner image; `Dockerfile` is a
  default-forbidden path in `harness.profile.json`, so the new file needs an exception before it exists.
- **Impact**: one new file at the repository root, built only by its own Make target; `Dockerfile.alpine` and the
  `opendb-node` image keep their exact bytes and context. The admission gate gains one dockerfile subject.
- **Rollback**: delete the file and its Make targets; no other path reads it.

### BR19-EX2 — Make targets that build and test the runner image
- **Reason**: `Makefile` is a default-forbidden path; an image that no target builds cannot be produced, and its
  refusal test must run the exact built image.
- **Impact**: additive targets only (`runner-image`, `runner-image-inputs`, `runner-image-test`); no existing
  target or variable changes.
- **Rollback**: delete the added targets; the rest of the Makefile is untouched.

### BR19-EX3 — the binary register and the admission register data
- **Reason**: the owner decision and the conductor's consequence require `executableSha256` on each binary entry
  of `tools/admission/binaries.json`, which the verification schema, the image row of the register and its
  verdicts all read.
- **Impact**: `tools/admission/**` and `admission/**` change together and stay byte-consistent; the gate reads
  one more field. No decision is added: an image verdict that is blocked or closure-unverified stops this branch
  and is reported, not excepted.
- **Rollback**: revert the register commit; `executableSha256` is additive, so no reader breaks on its absence
  once the binding default is reverted in the same revert.

### BR19-EX4 — the recovery package's entry point
- **Reason**: `packages/sentbase-recovery/bin/sentbase-recovery.mjs` is what a packaged install (and the runner
  image) executes. The binding mode is decided from the argv and the environment, so the entry point must call
  `makeRunCommand({ mode: parseMode(...) })`; leaving it on the default export would hard-code `image` and make
  `--lab` unreachable from a real install.
- **Impact**: one file, seven lines; it imports two functions instead of one and passes the mode. Nothing else in
  the package reads it.
- **Rollback**: revert the file; the default `runCommand` export still works and still defaults to `image` mode.

### BR03-EX1 — no exception used
- The binding branch (`feat/recovery-binary-binding`) changed only `packages/sentbase-recovery/**`,
  `tools/recovery-lab/**`, `tests/recovery-lab/**`, `docs/recovery/**` and `BRANCH.md`. `tools/admission/**` and
  the `Makefile` were read, never written; the register change is this branch pair's `BR19-EX3`.

## Owner questions and answers

1. **Where the pinned bytes come from at start-up.** (A) keep the binary in the tenant image and pin it in
   config, (B) have the runner download and verify at start-up, (C) bake both binaries into a sentbase-built
   runner image pinned by digest.
   - Answer 2026-12-08, verbatim: "Image sentbase dédiée (Recommandé)". (C). This branch pair implements it:
     the image branch builds the image, the binding branch is the mechanism the image feeds.
2. **Where the release pin lives for a tenant.** (A) the tenant writes the executable digest in config,
   (B) the register gains `executableSha256` and the runner falls back to it.
   - Decided by the conductor as a consequence of Q1: (B). `tools/admission/binaries.json` gains the
     executable digest of each baked binary, and the image bakes the list so a tenant image needs no pin at all.
     The per-config pin stays, restricted to `lab` mode.

## Licences of what enters the image
- `node:26-bookworm-slim` (the stage that supplies the Node binary) and `debian:bookworm-slim` (the runtime
  base) — **Debian base images, and the runtime stage is not exclusively permissively licensed.** Read from the
  pinned digest of `debian:bookworm-slim`: 88 installed packages, including `coreutils` 9.1-1, `tar`
  1.34+dfsg-1.2+deb12u1, `sed` 4.9-1+deb12u1, `gzip` 1.12-1, `bash` 5.2.15-2+b13 and `libc6` 2.36-9+deb12u14,
  with the distribution's notices at `/usr/share/common-licenses/` (GPL-1, GPL-2, GPL-3, LGPL-2.1, LGPL-3 and
  others). GNU coreutils, `tar`, `sed`, `gzip` and `bash` are **GPL-3.0-or-later / GPL-2.0-or-later** components,
  and glibc is **LGPL-2.1-or-later**: the runtime stage therefore carries copyleft components, which the
  repository's MIT-only rule cannot accept as ordinary dependencies.
- `s5cmd` v2.3.0 — MIT (register entry `license: MIT`).
- `kubectl` v1.37.3 — Apache-2.0 (register entry `license: Apache-2.0`).
- The recovery package — MIT (first-party).
- No npm dependency is installed into the image: the CLI runs from its own compiled `dist`, so no copyleft enters
  through a transitive Node package. The copyleft in this image comes from the OS base alone.
- **Owner follow-up (publication + OS base), recorded and not excepted here**: publishing this image needs the
  **OS-base treatment of the admission gate** — the owner exception family for OS bases — together with CI
  publication and the digest scan (see the follow-up under Lot 5). It also needs the notices the GPL/LGPL
  components require to travel with the published artefact. **No exception is added to the gate by this branch
  pair**, and an image whose admission verdict is unverified is not published (MASTER.md licence rule; the
  register's own blocked/closure-unverified rule).

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints (both branches)**
  - [x] Worktrees `tmp/recbind` and `tmp/runimg`; branches `feat/recovery-binary-binding` (on
        `feat/lot-0.2b-step6b`) and `feat/recovery-runner-image` (on the former). Free space recorded per lot.
        Ported onto `origin/main` (merged PR #63, rounds 3-5) as `feat/recovery-runner-image-v2` in
        `tmp/runimg2`: main's admission fixes (`REQUIRED_BINARIES`, pattern detection anywhere with
        full-span coverage, filename-bound and URL-bound checksums, mandatory evaluation day, required
        status fields incl. exceptions/earliestExpiry, global-minimum expiry) are kept; the port adds
        `executableSha256`, the runner Dockerfile, targets, runtime binding, image test and docs.
  - [x] Scope boundaries declared for both branches, merged here; exceptions `BR19-EX1/2/3` and the unused
        `BR03-EX1` declared with reason, impact and rollback.
  - [x] Design written: binary sources, two modes, TOCTOU preconditions, mandatory binding, the register as
        single source, the image build, the baked manifest, the image test.

### `feat/recovery-binary-binding` — the binding mechanism
- [x] **Lot 1 — the binding module** — `src/binding.ts`: registry reader, platform mapping, streaming SHA-256,
      `BinaryBinding`. Failing test first (`test/binding.test.ts`).
- [x] **Lot 2 — config and pin resolution** — `binaries.<name>.{path, sha256, platform}` validated in
      `config.ts`; `pinFor` refuses an archive digest, a `lab-only` entry or another platform.
- [x] **Lot 3 — the runner executes the bound path** — `S3Client`, `ExecTransport`, asynchronously bound
      `spawn()`; `doctor` reports each binding; a refused pin refuses with zero child processes.
- [x] **Lot 4 — lab alignment** — `versions.json` `s5cmd.executableSha256`, `labResolver()`, `prove.ts` and
      `drill.ts` pass a resolver everywhere.
- [x] **Lot 5 — docs** — `RUNBOOK.md` §1/§2, `ASSUMPTIONS.md` U9, `REGISTER.template.md` runner-binaries table.
      Superseded in part by this round: see Lot 7.
- [x] **Lot 6 — Gates (binding branch)** — `make lint`, Rust `make test`, `make vitest` (1381 tests),
      `make check-ts`, `make check-no-python`, `scope-check: OK (25 paths)`, attribution guard over
      `origin/feat/lot-0.2b-step6b..HEAD`.

### `feat/recovery-runner-image` — the image and its binding defaults
- [x] **Lot 1 — `executableSha256` in the binary register** — failing schema tests first (missing, malformed,
      archive-equal), then `tools/admission/pins.ts`, the schema and `binary-pins.ts`, and the committed
      register.
- [x] **Lot 2 — the image** — `Dockerfile.recovery-runner`, `make runner-image` building from digest-pinned
      bases and baking `/usr/local/lib/sentbase-recovery/baked-digests.json`.
- [x] **Lot 3 — binding defaults (round 0)** — `FileBinaryResolver` defaulted `s5cmd`/`kubectl` to the baked
      paths and digests with the config winning. **Replaced in Lot 7**: image mode read-only, lab the only
      override.
- [x] **Lot 4 — the image test (round 0)** — `make runner-image-test` offline, read-only, as uid 1000.
      **Replaced in Lot 8**: it tampered with a substituted file and a config override.
- [ ] **Lot 5 — admission: BLOCKED, owner follow-up**
  - [ ] The image is a release subject of the register, scanned with `make admission-scan`, verdicts recomputed.
        **Not done, for four reasons this branch cannot resolve:**
    1. every image row of the register comes from `tools/cnpg-lab/versions.json`, and the scanner reads its
       subject as `repository@digest` — a digest of an image published by someone else. A local build has no such
       reference, so it has no row the scanner can name.
    2. the scanner wants the upstream SBOM attestation of the artefact it scans; a local build produces its own
       attestation (or none), and the gate would be reading evidence about a different artefact.
    3. a local build can only be recorded `no-image-evidence` or `closure-unverified`, and both verdicts stop this
       branch by its own rule ("a blocked or closure-unverified verdict stops the branch and is reported, not
       excepted").
    4. conformity needs the image published to a registry from CI and scanned by digest there: publishing and
       deploying are outside what this branch may do.
  - [ ] **Owner follow-up (publication + OS base)**: publish the built image from CI under its own repository, add
        the row to `tools/cnpg-lab/versions.json` (or a runner-image equivalent), run `make admission-scan` on the
        digest, and record the verdict. At the same time, take the **OS-base treatment** of the admission gate for
        this image's Debian final stage (GNU coreutils, `tar`, `gzip`, `sed`, glibc), under the existing owner
        exception family for OS bases, with the notices the GPL/LGPL components require. Until then the image is a
        build and an offline test, not an admitted release artefact.
  - [x] Licence section above corrected: the Debian final stage is not permissively licensed, and no gate
        exception is added by this branch pair.

### Review round 1 (binding + image) — cross reviews applied
Sources: `.h2a/REVIEW-RECBIND-chatgpt.md` (binding) and `.h2a/REVIEW-RUNIMG-chatgpt.md` (image). Test first, one
commit per finding group.

- [x] **Lot 7 — two modes: `image` read-only pins, `lab` explicit** (finding group A)
  - [x] Failing tests first: no config pin, no cwd register and no `PATH` can re-point an `image`-mode binding; a
        missing, incomplete, malformed or foreign-platform manifest is terminal; `lab` accepts config pins, the
        `docker` baseline and a register file; mode comes from `--lab` / `SENTBASE_RECOVERY_MODE`.
  - [x] `binding.ts`: `RUNNER_IMAGE_MANIFEST` at the fixed absolute path, `readBakedManifest` requiring exactly
        `s5cmd` and `kubectl` with canonical absolute paths and the running platform, `FileBinaryResolver` in
        `image` mode ignoring config/register/`PATH`, `parseMode`, `pinFor` per mode.
  - [x] P2 folded in: the bare-name fallback is removed (it could never satisfy the absolute-path rule) and the
        documented contract matches the code.
  - [x] `doctor` reports the mode as a level-0 `binary-mode` finding; docs name both modes.
- [x] **Lot 8 — TOCTOU: immutable storage and a hash before every spawn** (finding group B)
  - [x] Failing tests first: uid 0 refused; a group/other-writable binary or parent directory refused; a binary
        under a writable mount refused; a second spawn re-hashes and sees a rewrite that kept size, mtime and
        inode identity.
  - [x] `binding.ts` image mode: `assertImmutable` (uid, ownership and mode of the binary and every parent up to
        `/`, read-only mount from `/proc/self/mountinfo`), no metadata-only cache; `lab` keeps the hash-before-
        spawn check and the docs say the immutability guarantee does not hold there.
  - [x] `docs/recovery/RUNBOOK.md` + `ASSUMPTIONS.md`: what the guarantee is and is not, per mode.
- [x] **Lot 9 — binding mandatory in every exported execution API** (finding group C)
  - [x] Failing tests first, with zero-spawn assertions: `S3Client` without a binding refuses instead of running
        `s5cmd`; `ExecTransport` on a `kubectl` transport without a binding refuses; `doctor` skips
        `makeTransport`, `probeExecUser` and the S3 probe when a needed binary is refused.
  - [x] `s3.ts`, `transport.ts`, `commands.ts`: no unbound fallback for `s5cmd`/`kubectl`; the docker client
        baseline is `lab`-only; `resolver.binding()` is called so a refusal is a refusal, not a throw before
        `checkBinding()` collects it (P2).
- [x] **Lot 10 — integrity failures are terminal** (finding group D)
  - [x] Failing tests first: a `BinaryBindingError` from a spawn mid-run reaches the caller as an integrity
        failure, is not swallowed as a target failure, and stops the archive retries and the restore/backup
        cleanup paths.
  - [x] `commands.ts`, `archive-run.ts`, `restore-live.ts`, `backup-run.ts`: `BinaryBindingError` with
        `kind: "integrity"` propagates; other errors keep their current handling.
- [x] **Lot 11 — the image build derives from the register** (finding group E)
  - [x] Failing tests first: `runner-image-inputs` validates instruction structure (an `ADD`/`RUN` line, not a
        comment), URL version, platform and release scope; `pins.ts` normalizes digests and requires equality for
        bare executables and inequality for archives; the executable digest can be derived from a verified archive.
  - [x] `Dockerfile.recovery-runner`: the validated register copied into the build context and read by the build,
        an isolated download-and-verify stage (archive first, executable second, strict `sha256sum -c`), only
        verified files handed to the runtime stage, explicit CA bundle and `HOME` for uid 1000.
  - [x] `tools/admission/runner-image-inputs.ts`, `pins.ts`, `binary-pins.ts`; `Makefile` target that copies the
        validated register into the context.
- [x] **Lot 12 — the image test starts from the image ID and tests the installed binaries** (finding group F)
  - [x] Derived containers from the exact image ID (never a mutable tag), default production configuration, both
        binaries tampered, expected and actual digests asserted separately, real exit status checked, and a
        refused binary proven never to run; HTTPS connectivity proven from inside the image when the host gives
        the test a network (`RUNNER_IMAGE_TEST_NETWORK=bridge`), and the baked CA bundle proven instead on the
        offline host (the test report records which of the two it proved).
- [ ] **Lot 13 — Gates (this round)**
  - [x] `make lint`, `make test`, `make vitest MAXWORKERS=2`, `make check-ts`, `make check-no-python`,
        `make runner-image-test` — RESUME NOTE 3 gate list, run 2026-12-09 (vitest: 80 files, 1456 tests,
        including `tests/recovery-image/`; one earlier vitest run lost only the unrelated parity pgwire smoke
        test, killed at exit 143 under host load, and the rerun passed it).
  - [ ] `SCOPE_RANGE=feat/lot-0.2b-step6b...HEAD make scope-check`,
        `make check-attribution ATTRIBUTION_RANGE=feat/lot-0.2b-step6b..HEAD`, `make check-admission-offline`,
        `make check-admission`, `make check` — not in the RESUME NOTE 3 list; run by the conductor after
        committing, on the committed range.
  - [x] Built test images and `target/` removed; free space above the 50 GB stop line (57 GB after cleanup,
        2026-12-09; the shared toolchain image is kept).
  - [ ] PR body = this `BRANCH.md`; owner sign-off.

### Review round 2 (ChatGPT GPT-6.2 review of `feat/recovery-runner-image-v2`) — applied

Source: `.h2a/REVIEW-RUNIMG2-chatgpt.md` (verdict CHANGES). One test per finding; every guarantee of round 1
kept. Docker was not reachable from the builder sandbox, so the gates below the findings were run as host
equivalents and the conductor reruns the `make` forms.

- [x] **P0 — manifest immutability enforced** (`binding.ts`): the baked manifest now gets the executables'
      storage checks in image mode — root-owned, writable by no one, no symlink at any path component, on a
      read-only mount — asserted by `FileBinaryResolver` before any digest from it is accepted (and by
      `readBakedManifest` when given a probe); image mode also refuses a symlinked binary component. Tests:
      writable, foreign-owned, symlinked and writable-mounted manifests, plus a symlinked binary.
- [x] **P0 — docker transport refused in image mode** (`binding.ts`, `transport.ts`, `commands.ts`):
      `assertDockerTransportAllowed` refuses `docker` in image mode with kind `integrity`; `ExecTransport`
      refuses at construction when given the mode; every command binds its container client through the
      helper, and `doctor` reports the refusal as a level-3 finding without probing. Allowed in `lab` only.
      Tests: helper, transport constructor, doctor report and zero-spawn backup.
- [x] **P0 — production mode enforced in the packaged image** (`binding.ts`, `Dockerfile.recovery-runner`):
      the image bakes a root-owned read-only production marker (`production.json`, mode 0555) beside the
      manifest; `parseMode` and a `lab` resolver under the marker refuse terminally with kind `integrity`.
      Tests: marker-injected `parseMode`/resolver, plus the image test's marker and refusal steps.
- [x] **P1 — integrity refusals terminal in every phase**: one shared predicate `isIntegrityRefusal`
      (`isIntegrityFailure` kept as alias) is checked before any downgrade — optional heartbeat writes
      (`archive-run.ts`), completion-marker publication (`backup-run.ts`), verification listing, heartbeat
      and manifest reads and prune record reads (`commands.ts`), doctor probes, the init history read, lock
      acquisition, and the restore heartbeat read and every replay handler (`restore-live.ts`, via
      `aliveOrFallback`/`tailOrEmpty`). Tests: archive heartbeat, backup marker, verify in all three reads,
      restore heartbeat and replay log-truncation.
- [x] **P1 — missing bound files are integrity refusals** (`binding.ts`): missing, non-regular, unreadable
      and non-executable bound files, and a file that becomes unreadable before hashing, all carry
      `kind: "integrity"`. Test: all four shapes through `isIntegrityRefusal`.
- [x] **P1 — lab digest derived from the admission register** (`tools/recovery-lab/common.ts`,
      `versions.json`): `labResolver()` reads `tools/admission/binaries.json` at run time and refuses if the
      lab archive no longer matches the registered one; the duplicated `executableSha256` copy is removed
      from `versions.json` (lab archive aligned to the registered v2.3.0). Tests: no second copy, pin equals
      the register's digest, archive equality with the register.
- [x] **P1 — image ID captured from the build** (`Makefile`): `docker build --iidfile` writes
      `tmp/ci/runner-image-id` directly; the post-build `docker image inspect` of the mutable tag is gone
      and the image test still runs that exact ID. Test: static assertions on the Makefile.
- [x] **P1 — APT authentication kept on** (`Dockerfile.recovery-runner`, `runner-image-inputs.ts`): the
      `trusted=yes` / `AllowInsecureRepositories` snapshot stage is removed; the CA bundle is copied from
      the digest-pinned Node stage (count asserted at build) and no package is installed. Test: static
      assertions (no `trusted=yes`, no insecure options, no `apt-get`, bundle `COPY`, marker `chmod`).
- [x] **P2 — test gaps closed**: manifest-storage tests (P0 above); heartbeat and completion-marker terminal
      tests in `archive-run.test.ts`/`backup-run.test.ts`; the image test now also proves production-mode
      refusal and a group-writable-manifest refusal in derived images, with both checks in its report.
      Lab TOCTOU remains the documented lab limitation, unchanged.
- [x] **Gates (host equivalents, 2026-12-09; Docker unreachable in the sandbox)** — `cargo fmt --check` and
      `cargo clippy -- -D warnings` pass; `check-ts` pass; vitest recovery suite 501 pass; full vitest
      1470 pass with only `protection-probe.test.ts` (20 tests) failing on the host `TMPDIR` inside the
      worktree (its OUT-under-cwd refusal; passes on a pristine archive outside that layout, and the
      conductor's in-container run has `TMPDIR` outside the workspace); `check-no-python` pass;
      `scope-check` OK (44 paths, `SCOPE_RANGE=origin/main...HEAD`); `bash -n` on the image test; disk
      above the 50 GB stop line before every run (52 GB free at the last check); `target/` created by the
      host clippy run removed. The conductor reruns the `make` forms, including `runner-image-test`.

### Review round 3 (DeepSeek) — applied

Source: `.h2a/REVIEW-deepseek.md` (verdict CHANGES). One test per finding; every guarantee of rounds 1-2 kept.

- [x] **P1 — rendered tenant pod runs the sentbase runner image by digest** (`config.ts`, `render.ts`):
      the `<tenant runner image: ...>` placeholder is removed. The configuration gains `runnerImage`, validated
      at parse when present (`isRunnerImageReference`: a name with an `@sha256:<64 lowercase hex>` digest — a
      tag alone, the placeholder and a malformed digest all refuse), and `runnerImageFor` refuses
      `renderDeployment`/`renderCronJob`/`renderAll` without it, naming the field and the expected form. A
      `docker` (lab) source still renders settings only and needs no image. Tests: both pod specs carry the
      digest reference, render refuses absent/tag/placeholder/malformed, config validation accepts and refuses
      the same shapes, `RUNBOOK.md` §2 documents the field.
- [x] **P1 — `--lab` implemented in the CLI parser** (`cli.ts`): `parseArgs` accepts `--lab` (default `lab:
      false`, listed in `usage()`), matching `binding.ts` `parseMode`, which already judged the flag. `main`
      now also judges a `--lab` invocation through `parseMode` before dispatch, so a flag contradicting
      `SENTBASE_RECOVERY_MODE=image` refuses at exit 3 before the command runs, and the production-marker
      refusal under the baked marker (binding tests, image test step 5b) is the same code path. Tests: the
      documented `doctor --config c --lab` line parses and dispatches instead of exiting 64, and the
      contradiction refuses with zero dispatches.
- [x] **P2 — `bindOrRefuse` no longer re-reads the manifest in its catch** (`binding.ts`): in `image` mode the
      catch reports no path instead of calling `configuredPath` (which re-reads the baked manifest and re-judges
      its storage, throwing again and aborting `doctor` on the first binary); in `lab` mode the lookup stays a
      map read. A group-writable or missing manifest now reaches `doctor` as a level-3 `binary-binding` finding
      and the report completes. Tests: `bindOrRefuse` resolves a refusal (message and empty paths) where
      `configuredPath` still throws, and a commands-level `doctor` over a group-writable manifest exits 3 with
      the level-3 finding on stdout instead of rejecting.
- [x] **P2 — baked manifest generated during the image build** (`Dockerfile.recovery-runner`, `Makefile`): the
      runtime stage copies `binaries.verified.json`, generates `/usr/local/lib/sentbase-recovery/baked-digests.json`
      from it with the image's Node (platform checked against the declared build argument, `release` scope and
      `executableSha256` required), re-checks both digests against the installed files with a strict
      `sha256sum -c`, then removes the register copy. The context no longer carries or tars a pre-generated
      `runner-image-manifest.json`; `make runner-image` still writes the register-derived manifest after the
      build so the image test proves the baked one equals it. Tests: static assertions on the Dockerfile
      (generation, platform check, `sha256sum -c`, no copied manifest) and on the Makefile context.
- [x] **P2 — `SENTBASE_RUNNER_PLATFORM` declared and checked** (`Dockerfile.recovery-runner`,
      `tools/admission/runner-image-inputs.ts`): the runtime stage declares `ARG SENTBASE_RUNNER_PLATFORM` and
      refuses a register whose platform differs; `dockerfileProblems` refuses a Dockerfile that never declares
      the argument `buildArgs` passes. Tests: a fixture without the declaration is refused; the committed
      Dockerfile declares it.
- [x] **P2 — two statements on one line split** (`transport.ts`, `commands.ts`): the merge-artifact lines at
      `streamWriteToValidatedPath` and in `defaultDoctor` are now one statement per line, behaviour unchanged.
- [x] **Build blocker found while verifying the manifest generation** (`Dockerfile.recovery-runner`): the
      round-2 `nodedist` stage copied `/etc/ssl/certs/ca-certificates.crt` from the pinned slim Node image,
      which carries no such file (verified in the pinned digest: no `/etc/ssl/certs` at all), so the image
      build failed before the runtime stage on any machine. The bundle is now generated in that stage from the
      pinned Node binary's built-in Mozilla root store (`node:tls` `rootCertificates`, 118 PEM roots counted
      at build, `-ge 50` assertion kept) — still no `apt`, no new pin, still copied from `nodedist` into the
      runtime stage. Test: static assertions (generation present, the old `cp` gone) plus the built image.
- [x] **Gates** — GATES-PENDING
