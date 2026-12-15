# Toolchain image on a hardened base (2026-12-14)

Status: implemented in worktree `tmp/toolchain-slim` (branch `chore/toolchain-slim-kiri`), not pushed.
Owner request: `sentbase-toolchain` weighed 2.48 GB and was built twice, once per Docker engine.
Repin: worktree `tmp/tcrepin` (branch `chore/toolchain-repin-node-dev`) moves the `nodedev` base to the
`2026-12-14` security rollout — Node 26.15.0, npm 11.21.3 — see
"Repin to the 2026-12-14 security rollout" below.

## What changed

- `tools/Dockerfile.pins`: new stage `nodedev` —
  `ghcr.io/rhanka/base/node-dev@sha256:c5040cd55a12d3a71cda6e9cdab192daf9df12f084959d41b5cde687e2fc5b51`
  on the `2026-11-24` rollout (apko + Wolfi, cosign-signed, SBOM + provenance, Node 26.13.1 built in, no
  Python interpreter or package), moved to the `2026-12-14` rollout on this branch (Node 26.15.0, see
  below). The image is pulled by the build and dropped again by the admission scan (`KEEP=1` keeps it).
  The `rust`, `node`, `musl` and `actionlint` stages stay: `musl` and
  `actionlint` are used unchanged, and `rust`/`node` are kept as register and rule 8 inputs.
- `Makefile` (`toolchain`): the image is now `FROM` the `nodedev` pin plus six exact Wolfi packages
  (`TOOLCHAIN_APK`). The two-stage node copy, `rustup component add` and the `rust:bookworm` base are gone;
  the apk cache is removed in the same layer.
- Round 2 of the review added two packages the suites need and the base does not provide: Wolfi
  `make=4.4.1-r14` and GNU `grep=3.12-r12`. `tools/workflow.test.mjs` runs `make commit` and `make push`,
  `tests/tools/makefile-paths.test.ts` runs the `audit-sentropic-*` targets, and those targets pass
  `--include` to grep, which the base's busybox grep rejects. `make vitest`, `make test-workflow` and
  `make check` are green on this image.
- Wolfi's make is GNU make 4.4, which also hands exported variables to `$(shell ...)`. A command-line
  `MSG` still recursive at the first `$(shell ...)` of the `Makefile` therefore ran `$(shell touch …)` from
  a commit message at parse time, and `make test-workflow` caught it. `MSG` is now simply expanded from
  `$(value MSG)` at the top of the file, before any `$(shell ...)`.
- The tag hashes the **whole recipe**: the `nodedev` digest, every package and version of `TOOLCHAIN_APK`,
  the recipe lines, and the content of `rust-toolchain.toml`. `TOOLCHAIN_RECIPE` is both the hashed text
  and the Dockerfile piped to `docker build`, so one edit cannot update one and not the other. Current tag
  `sentbase-toolchain:v1-1f5b8f6f8bbbcabb` (was `v1-ff9a01d057a2608b` with `make` alone, `v1-ba8405518b4410fb`
  with the four round-1 packages, and `v1-3abf70205804206a` when the tag hashed the base digest alone). With the old tag a `rust-1.100` bump,
  a `glibc-dev` bump or a `rust-toolchain.toml` edit reused the stale local image while a fresh checkout or
  CI built another compiler under the same tag.
- `TOOLCHAIN_RUN`/`ADMISSION_RUN` and `cargo-audit` lost the `RUSTUP_TOOLCHAIN` shim (no rustup in the
  image). `poc-musl` keeps its shim: it still runs in `rust:alpine`.
- No `TOOLCHAIN_CONTEXT` variable and no `--context` flag: `docker` follows the ambient context, `kiri`
  (unix:///run/kiri/docker.sock, API 27.5.1, overlayfs) on this host.

## Pinned inputs, the rolling Wolfi repository, and how to bump

| Input | Pinned value | Where |
|---|---|---|
| Base image | `ghcr.io/rhanka/base/node-dev@sha256:11975b72…62f2dd` (2026-12-14 rollout) | `tools/Dockerfile.pins`, stage `nodedev` |
| Rust, clippy, rustfmt | `rust-1.100=1.100.1-r1` | `Makefile`, `TOOLCHAIN_APK` |
| C compiler | `gcc=16.2.0-r5` | `Makefile`, `TOOLCHAIN_APK` |
| Linker | `binutils=2.47-r4` | `Makefile`, `TOOLCHAIN_APK` |
| libc headers | `glibc-dev=2.44-r25` | `Makefile`, `TOOLCHAIN_APK` |
| GNU make | `make=4.4.1-r14` | `Makefile`, `TOOLCHAIN_APK` |
| grep with `--include` | `grep=3.12-r12` | `Makefile`, `TOOLCHAIN_APK` |

The six direct packages carry exact versions, so none of them resolves live: without the pins the image
would link with whatever gcc and glibc Wolfi served that day. This is not a lock on the whole image — the
Wolfi packages those six pull in transitively are not pinned, so `apk add` resolves them at build time and
two builds under the same tag can differ in that transitive set. Wolfi is a rolling repository and prunes
old builds — once `1.100.1-r1` is dropped, `apk add` fails instead of silently installing something else.
That failure is the bump signal, and the procedure is:

1. Read the versions the Wolfi index serves, from the current toolchain image (it already has the Wolfi
   repository configured): `docker run --rm --user 0 <tag> sh -c 'apk update && apk list -v "rust-1.*" "gcc-1*" "binutils-2.*" "glibc-dev" "make" "grep"'`.
   Take the newest `-rN` of the package you pin (`apk list -v` also prints `-doc`/`-dev` subpackages) and stay
   on the same `rust-1.NN` name unless you are moving the series; if the version you want is gone, it was pruned
   and the newest available is the bump.
2. Edit `TOOLCHAIN_APK` in the `Makefile` (packages and versions), or the `nodedev`/`rust`/`node` digests
   in `tools/Dockerfile.pins` for a base bump.
3. The tag changes by construction: `make -n toolchain | head -3` shows the new
   `sentbase-toolchain:v1-…`, and `make toolchain` builds it instead of reusing the old one.
4. Verify: `make check-image-inputs` (digests, exact versions, `rust-toolchain.toml` agreement; and
   `make test-image-inputs` for the gate itself), `make check-base-pull`, then the version probe
   `docker run --rm <tag> sh -c 'rustc -V; gcc --version | head -1; make --version | head -1; grep --version | head -1; node -v'`, then
   `make lint`, `make test`.
5. No mirror, no snapshot and no credential is involved. The pins cover the six direct packages; the
   transitive ones come from the same rolling repository at build time.

## Repin to the 2026-12-14 security rollout

`rhanka/base-images` published rollout `2026-12-14`
(`chore(rollout): 2026-12-14 config-change, initial (security)`, commit `8f3be71`): `rollout.json`
moves `node-dev` from `sha256:c5040cd5…5b51` to `sha256:11975b72…62f2dd`, lockSha256 `79a10617…a0249`,
on the Node.js 26.15.0 security release with npm moved to tar 8. This branch follows that pin.

- `tools/Dockerfile.pins`, stage `nodedev`: new digest, comment updated to Node 26.15.0 and to what the
  new npm ships. One file changes; `rust`, `node`, `musl` and `actionlint` keep their digests.
- `TOOLCHAIN_APK` does **not** move. `apk add --simulate` on the new base resolves all six exact pins —
  `rust-1.100 1.100.1-r1`, `gcc 16.2.0-r5`, `binutils 2.47-r4`, `glibc-2.44-dev 2.44-r25`,
  `make 4.4.1-r14`, `grep 3.12-r12` — in 21 packages, 1 215 MiB in 75 packages, with no downgrade
  proposed. The new base points at the same `https://packages.wolfi.dev/os` index, so the base bump is
  not a package bump and the `Makefile` stays untouched (`BR01-EX1` closed).
- Tag by construction: `sentbase-toolchain:v1-a01e17675fb50ef1` (was `v1-1f5b8f6f8bbbcabb`).
- What the base now carries: node `v26.15.0`, npm `11.21.3`, 54 apk packages (was 52: the rollout adds
  `glibc-2.44-iconv-common` and `wolfi-openssl-cbom`), no Python interpreter, no Python apk package.
  The 11 node-gyp `gyp/` scripts are gone; one `.py` file is left,
  `/usr/lib/libstdc++.so.6.0.36-gdb.py`, libstdc++'s GDB pretty-printer (not executable, no shebang), so
  the new evidence's `python` block is empty and the `python-present` reason disappears.
- Sizes on ambient `kiri`: `docker image inspect .Size` 434 995 807 B → 437 395 689 B (+2 399 882 B,
  +0.55 %), `docker images` SIZE 435 MB → 437 MB. The delta is the base: the recipe, the six packages
  and the tag inputs are otherwise identical.
- Versions in the built image: node 26.15.0, npm 11.21.3, rustc/cargo 1.100.1 (2026-11-25),
  gcc (Wolfi 16.2.0-r5) 16.2.0, GNU Make 4.4.1, GNU grep 3.12, apk-tools 2.14.13, 75 installed packages
  (was 71). The toolchain image's own `.py` files (17) are the `rust-1.100` `rustlib` pretty-printers and
  gcc's libstdc++/libisl GDB helpers; there is still no interpreter to run any of them.
- Admission: evidence `admission/evidence/images/11975b72…62f2dd.json` (54 apk packages,
  `os-release` wolfi/20230201, empty `python` block, closure verified) replaces the `c5040cd5…5b51` file,
  which the pin set no longer covers (`orphan-evidence` drift otherwise — one evidence file per pinned
  digest). `make admission-verdicts`: the `toolchain` row verdict is **blocked**, as it was before,
  recorded as-is: 27 reasons (22 `copyleft`, 5 `licence-not-allowed`), `python-present` dropped and
  `glibc-2.44-iconv-common` added. The register totals do not move: 419 subjects, 51 blocked,
  356 conforming, 12 exception-received; `admission/REPORT.md` now shows Python `no` for this row.
  No waiver: the scope is outside `policy.gatedScopes`, and every toolchain image on `main` is blocked.
- `make check-base-pull` on the new digest: `ghcr anonymous pull: rhanka/base/node-dev@sha256:11975b72… -> HTTP 200`.

## CI can pull the base anonymously

CI builds this image in every `make` job with `permissions: contents: read`,
`persist-credentials: false` and no registry login step, so the base must be readable with no credential.
`make check-base-pull` proves it with two unauthenticated calls: a pull token for
`repository:rhanka/base/node-dev:pull`, then a manifest HEAD carrying that token (fed to `curl` through
stdin, never printed and never an argument). Result: `HTTP 200` on `c5040cd5…5b51` and on
`11975b72…62f2dd` — anonymous pull confirmed; the same target returns `403` on a private repository name
and `404` on a wrong digest, so the result is not a blanket pass. Independently, `docker --config <empty dir>
manifest inspect ghcr.io/rhanka/base/node-dev@sha256:c5040cd5…5b51` resolved the OCI index with an empty
credential store.

The `lint` job of `.github/workflows/ci.yml` runs `make check-base-pull`, so a CI run repeats the proof on a
clean runner; `make check` stays offline. What that target cannot prove is the blob pull and the build that
follow: the first CI run on this branch is the merge gate for those.

## Rust path: Wolfi packages, not rustup

Wolfi ships `rust-1.100` 1.100.1 and provides `cmd:cargo-clippy`/`cmd:cargo-fmt`, i.e. clippy and rustfmt are
in the package. 1.100.1 is the current stable series (the previous image pinned rustup 1.100.0) and satisfies
`edition = "2024"` (needs ≥1.85). The workspace builds, lints and tests on it without a single change, so no
checksum-verified `rustup-init` was needed. Versions in the image at the time of the switch: rustc/cargo
1.100.1, clippy 0.1.100, rustfmt 1.11.0-stable, node 26.13.1, npm 11.21.2, gcc 16.2.0-r5, binutils 2.47-r4,
glibc 2.44-dev, libLLVM 22.1.8 (the repin below moves node and npm only, to 26.15.0 and 11.21.3).

`rust-toolchain.toml` is inert in this image: a non-rustup cargo never reads it, and the Wolfi package is
the single source of the compiler. `tools/check-image-inputs.mjs` now fails when the two drift apart — a
channel the installed series does not match, a component the package does not provide, or a dropped
`clippy`/`rustfmt` — so the file stays true instead of becoming a comment. Whether the pinned series is
still the current `stable` needs the Wolfi index and is checked at bump time (step 1 above).

## Sizes

| Measure | before | after |
|---|---|---|
| `docker images` SIZE, ambient `kiri` | 637 MB | 435 MB |
| `docker image inspect .Size`, `kiri` | 637,373,305 B | 434,995,930 B |
| `docker images` SIZE, `default` engine | 2.48 GB (legacy accounting) | not rebuilt there |

The image is 202.4 MB smaller (−31.8 %) and the second copy on the `default` engine no longer appears. The exact
pins cost no size: the four-package recipe measured 434,038,064 B, `make` adds 0.6 MB and GNU `grep` 0.3 MB. The
old image stays in the `default` store until someone prunes it:
`docker --context default rmi sentbase-toolchain:v1-236ca2b21a959ca8` (not run here).

The `2026-12-14` repin adds 2 399 882 B (+0.55 %): 434 995 807 B on `v1-1f5b8f6f8bbbcabb`
(`c5040cd5…5b51`) against 437 395 689 B on `v1-a01e17675fb50ef1` (`11975b72…62f2dd`), both measured with
`docker image inspect .Size` on ambient `kiri`. The recipe and the six packages are identical on both
sides, so the delta comes from the new base: two extra packages plus version changes of existing base packages
(Node.js 26.15.0, npm on tar 8); it was not broken down per package.

## Timings (ambient `kiri`, CLI serialised, `nice -n 19`)

| Command | before | after |
|---|---|---|
| `make toolchain` | 25.7 s with every layer in the build cache | 97.2 s from scratch (apk add 50.7 s, layer export 45.1 s); 65.4 s to rebuild the exact-pin recipe with the base layers already in the store; 0.02 s once the tag exists |
| `make toolchain` after the `2026-12-14` repin | — | 101 s from `make` to the built tag: base pull 18 s, `apk add` 30 s, layer export 44 s (the base layers were cold; the tag did not exist) |
| `make lint` | 5.7 s warm | 43.4 s on the first run after the switch (workspace recheck), 7.8 s warm |
| `make test-node` | 50.2 s warm | 3.3 s warm (187 tests) |
| `make test` | not measured | 250.7 s, green |

The `before` build time is a cache-hit rebuild, not a cold one; `make test-node` timings are contaminated by host
load (one run was killed externally after 1 381 s and the next went through unchanged).

## Verification on the ambient context

- Bind mount of the worktree at `/workspace`, `--user $(id -u):$(id -g)`: files created in the container are
  owned by the host user (`1000:1000`), `CARGO_HOME` on the mount is writable, `cargo metadata` works on it.
- No Python interpreter or package: `python3` and `python` are absent and `apk list` matches no Python
  package. The scan does report 11 `.py` files, all under
  `/usr/lib/node_modules/npm/node_modules/node-gyp/gyp/` — node-gyp's gyp scripts shipped inside npm, with no
  interpreter to run them.
- Gates run on the new image: `make lint`, `make test`, `make check-no-python`, `make scope-check`,
  `make check-image-inputs`, `make test-image-inputs`, `make check-base-pull` (`HTTP 200`, above). Round 2
  added `make vitest`, `make test-workflow` and the whole `make check` pipeline to that list, which is what
  the missing `make` blocked: `make check` is green on `v1-1f5b8f6f8bbbcabb`.
- `make cargo-audit`: exit 0 on the exact-pin image, 1 641 advisories loaded, 297 crates scanned, no
  vulnerability, 9 allowed warnings: 2 unmaintained (`chrono`, `unsafe-libyaml`), 3 unsound
  (`event-listener`, `rustix`, `tokio`) and 4 yanked (`pin-project-lite`, `serde`, `serde_core`,
  `serde_derive`). `make sbom`: regenerated `admission/sbom/*.cdx.json` and left `git status` clean, so
  no SBOM drift against the committed files.

Gates re-run on `v1-a01e17675fb50ef1` (`2026-12-14` base), one at a time behind the `kiri` fleet lock,
03:29:26Z → 03:33:00Z, all exit 0: `make lint` 26 s, `make test` 62 s (792 cargo tests: 4 + 52 + 308 + 3 +
45 + 249 + 121 + 10, no failure), `make check-ts` 4 s, `make vitest` 78 s (83 files, 1 526 tests),
`make check` 41 s (whole pipeline, including `test-workflow`, `test-attribution`, `check-image-inputs`,
`test-image-inputs`, `check-admission` and the 423 admission unit tests), `make scope-check`,
`make check-no-python`, `make check-attribution` on `origin/main..HEAD`.

## Admission

The register enumerates every pin of `tools/Dockerfile.pins`, so the new base needed one scan and one recomputation:
`admission/evidence/images/c5040cd5…5b51.json` (52 apk packages, `os-release` wolfi/20230201, bash, no unpackaged
executable, closure verified) and `admission/verdicts.json` + `REPORT.md` at 419 subjects / 51 blocked. The
`toolchain` row verdict is **blocked**, 27 reasons, no covering decision:

- 21 `copyleft`: apk `apk-tools`, `bash`, `busybox`, `readline`, `gdbm`, `git`, `glibc-2.44`, `glibc-2.44-locale-posix`,
  `ld-linux-2.44`, `libcrypt1-2.44`, `libxcrypt`, `libsepol`, `libidn2`, `libunistring`, `libgcc`, `libstdc++`,
  `libatomic`, `keyutils-libs`, `libcom_err`, `ca-certificates-bundle`, `zlib`.
- 5 `licence-not-allowed`: `libldap-2.7` and `lmdb` (`OLDAP-2.8`), `libselinux` (`libselinux-1.0`), `sqlite-libs` (`blessing`), `tzdata` (`CC-PDDC`).
- 1 `python-present`: 11 `.py` files, all under `/usr/lib/node_modules/npm/node_modules/node-gyp/gyp/`. The
  evidence records no interpreter, no Python library, no Python apk package.

A blocked `toolchain` row never fails a gate: the scope is outside `policy.gatedScopes` (`release`,
`operator-only`), and every toolchain image on `main` is blocked too — `node:26-bookworm` with 907 reasons,
`rust:bookworm` with 893.

Rule 8 now follows the Node the toolchain actually runs: register.ts marks the `nodedev` stage as well as the
`node` stage, and the base — which has no Node tag and no `NODE_VERSION` in its environment — takes its major
from its own scan (`nodejs-26-official` 26.13.1-r0, falling back to the `dev.rhanka.base.track` label), refusing
a base whose Node cannot be read. A future `node-dev` bump to Node 27 is blocked on the stale pin instead of
passing on `node:26-bookworm`. `tools/check-image-inputs.mjs` requires the same stage to be digest-pinned, so a
mutable `nodedev` tag fails `make check-image-inputs` and its new test.

Pin usage after the switch: `nodedev`, `musl` and `actionlint` are read by the `Makefile`; `rust` and `node` are read
by `tools/check-image-inputs.mjs` only (every stage must stay digest-pinned), and `node` also feeds admission rule 8.
They stay in place, unused as build inputs.

On the `2026-12-14` repin the register moves by one scan: `admission/evidence/images/11975b72…62f2dd.json`
replaces the `c5040cd5…5b51` file (one evidence file per pinned digest; the old one becomes
`orphan-evidence` drift), and `make admission-verdicts` recomputes `verdicts.json` and `REPORT.md`. The
`toolchain` row is still **blocked**, still without a covering decision, and now reads 27 reasons: 22
`copyleft` (the same 21 plus `glibc-2.44-iconv-common`) and the same 5 `licence-not-allowed`. The
`python-present` reason is gone — the base's `python` block is empty — and `admission/REPORT.md` shows
Python `no` on that row. Totals do not move: 419 subjects, 51 blocked, 356 conforming, 12
exception-received. Rule 8 reads the new base's own scan, `nodejs-26-official` 26.15.0-r0, and the
scope stays outside `policy.gatedScopes`, so no waiver is opened and no gate fails on it.

## Rollback

`git revert` the code commits: the pins and the inline `toolchain` recipe come back byte for byte, and the
old image still exists on `kiri` as `sentbase-toolchain:v1-236ca2b21a959ca8` (also tagged `bench-before`, the
baseline copy). No other target changed behaviour.

For the `2026-12-14` repin, `git revert` of the pin and admission commits restores `c5040cd5…5b51`, the
old evidence file and the previous verdicts in one step; `sentbase-toolchain:v1-1f5b8f6f8bbbcabb` still
builds from that digest, and the new image `v1-a01e17675fb50ef1` stays usable if the revert is reverted.

## Proposal for the `rhanka/base-images` owner

Add `base/rust-dev` (melange recipe, published + cosign-signed like the rest): `node-dev`'s package set plus
Wolfi `rust-1.100`, clippy/rustfmt and `gcc binutils glibc-dev`, so every Rust repo stops repackaging them.
Budget: +347 MB compressed over `node-dev` (434 MB measured here for the whole image, 1 206 MiB installed in
71 packages). Smoke: `cargo --version`, `cargo clippy --version`, `cargo fmt --version`, `cargo metadata` on a
mounted workspace, and `! command -v python3`. Not edited here: that repository has its own owner.
