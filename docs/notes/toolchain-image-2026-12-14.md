# Toolchain image on a hardened base (2026-12-14)

Status: implemented in worktree `tmp/toolchain-slim` (branch `chore/toolchain-slim-kiri`), not pushed.
Owner request: `sentbase-toolchain` weighed 2.48 GB and was built twice, once per Docker engine.

## What changed

- `tools/Dockerfile.pins`: new stage `nodedev` —
  `ghcr.io/rhanka/base/node-dev@sha256:c5040cd55a12d3a71cda6e9cdab192daf9df12f084959d41b5cde687e2fc5b51`
  (apko + Wolfi, cosign-signed, SBOM + provenance, Node 26.13.1 built in, no Python). 87 MB in the local store.
  The `rust`, `node`, `musl` and `actionlint` stages stay: `rust`/`node` are still required by
  `tools/check-image-inputs.mjs` and by admission rule 8, `musl`/`actionlint` are used unchanged.
- `Makefile` (`toolchain`): the image is now `FROM` the `nodedev` pin plus Wolfi `rust-1.100=1.100.1-r1`
  (rustc, cargo, `cargo-clippy`, `cargo-fmt` in one package) and `gcc binutils glibc-dev` for linking only.
  The two-stage node copy, `rustup component add` and the `rust:bookworm` base are gone; the apk cache and
  `/var/cache/apk/*` are removed in the same layer. Image tag is derived from the `nodedev` digest.
- `TOOLCHAIN_RUN`/`ADMISSION_RUN` lost the `RUSTUP_TOOLCHAIN` shim (no rustup in the image, and a non-rustup
  cargo ignores `rust-toolchain.toml`, so nothing fetches a toolchain at run time). `cargo-audit` too.
  `poc-musl` keeps its shim: it still runs in `rust:alpine`.
- No `TOOLCHAIN_CONTEXT` variable and no `--context` flag: `docker` follows the ambient context, which is
  `kiri` (unix:///run/kiri/docker.sock, API 27.5.1, overlayfs) on this host.

## Rust path: Wolfi packages, not rustup

Wolfi ships `rust-1.100` 1.100.1 and provides `cmd:cargo-clippy`/`cmd:cargo-fmt`, i.e. clippy and rustfmt are
in the package. `rust-toolchain.toml` asks for the `stable` channel with clippy and rustfmt; 1.100.1 is the
current stable series (the previous image pinned rustup 1.100.0) and satisfies `edition = "2024"` (needs ≥1.85).
The workspace builds, lints and tests on it without a single change, so no checksum-verified `rustup-init`
was needed. Versions in the image: rustc/cargo 1.100.1, clippy 0.1.100, rustfmt 1.11.0-stable, node 26.13.1,
npm 11.21.2, gcc 16.2.0 (Wolfi), binutils 2.47, glibc 2.44-dev, libLLVM 22.1.8.

## Sizes

| Measure | before | after |
|---|---|---|
| `docker images` SIZE, ambient `kiri` | 637 MB | 434 MB |
| `docker image inspect .Size`, `kiri` | 637,373,305 B | 434,038,064 B |
| `docker images` SIZE, `default` engine | 2.48 GB (legacy accounting) | not rebuilt there |

The image itself is 203.3 MB smaller (−31.9 %); the second copy on the `default` engine no longer appears,
because nothing is built there any more. The old image is still in the `default` engine store until someone
prunes it: `docker --context default rmi sentbase-toolchain:v1-236ca2b21a959ca8` (not run here).

## Timings (ambient `kiri`, CLI serialised, `nice -n 19`, load average 8–23)

| Command | before | after |
|---|---|---|
| `make toolchain` | 25.7 s with every layer in the build cache | 97.2 s from scratch (apk add 50.7 s, layer export 45.1 s); 0.02 s once the tag exists |
| `make lint` | 5.7 s warm | 43.4 s on the first run after the switch (workspace recheck), 7.8 s warm |
| `make test-node` | 50.2 s warm | 3.3 s warm (187 tests) |
| `make test` | not measured | 250.7 s, green |

The `before` build time is a cache-hit rebuild, not a cold one; the old definition was never rebuilt from
scratch in this session. `make test-node` timings are contaminated by host load: one intermediate run was
killed externally after 1 381 s during a load spike and the next run went through unchanged.

## Verification on the ambient context

- Bind mount of the worktree at `/workspace`, `--user $(id -u):$(id -g)`: files created in the container are
  owned by the host user (`1000:1000`), `CARGO_HOME` on the mount is writable, `cargo metadata` works on it.
- `python3` and `python` are absent; `apk list` matches no Python package.
- Gates run on the new image: `make lint`, `make test`, `make check-no-python`, `make scope-check`,
  `make check-image-inputs`.

## Admission

The register enumerates every pin of `tools/Dockerfile.pins`, so the new base needed one scan and one recomputation:
`admission/evidence/images/c5040cd5…5b51.json` (52 apk packages, `os-release` wolfi/20230201, bash, no unpackaged
executable, closure verified) and `admission/verdicts.json` + `REPORT.md` at 419 subjects / 51 blocked. The
`toolchain` row verdict is **blocked**, 27 reasons, no covering decision:

- 21 `copyleft`: apk `apk-tools`, `bash`, `busybox`, `readline`, `gdbm`, `git`, `glibc-2.44`, `glibc-2.44-locale-posix`,
  `ld-linux-2.44`, `libcrypt1-2.44`, `libxcrypt`, `libsepol`, `libidn2`, `libunistring`, `libgcc`, `libstdc++`,
  `libatomic`, `keyutils-libs`, `libcom_err`, `ca-certificates-bundle`, `zlib`.
- 5 `licence-not-allowed`: `libldap-2.7` and `lmdb` (`OLDAP-2.8`), `libselinux` (`libselinux-1.0`), `sqlite-libs` (`blessing`), `tzdata` (`CC-PDDC`).
- 1 `python-present`: 11 `.py` files, all under `/usr/lib/node_modules/npm/node_modules/node-gyp/gyp/` — node-gyp's
  gyp scripts shipped inside npm. The evidence records no interpreter, no Python library, no Python apk package.

A blocked `toolchain` row never fails a gate: the scope is outside `policy.gatedScopes` (`release`,
`operator-only`), and every toolchain image on `main` is blocked too — `node:26-bookworm` with 907 reasons,
`rust:bookworm` with 893. `tests/admission/register.test.ts` asserts the new counts of `tools/Dockerfile.pins`
entries (38 distinct digests, 5 pins); no assertion was loosened, and no decision or waiver was added.

Pin usage after the switch: `nodedev`, `musl` and `actionlint` are read by the `Makefile`; `rust` and `node` are read
by `tools/check-image-inputs.mjs` only (all four stages must stay digest-pinned), and `node` also feeds admission rule 8.
They stay in place, unused as build inputs.

## Rollback

`git revert` the two code commits: the pins and the inline `toolchain` recipe come back byte for byte, and the
old image still exists on `kiri` as `sentbase-toolchain:v1-236ca2b21a959ca8` (also tagged `bench-before`, the
baseline copy). No other target changed behaviour.

## Proposal for the `rhanka/base-images` owner

Add `base/rust-dev` (melange recipe, published + cosign-signed like the rest): `node-dev`'s package set plus
Wolfi `rust-1.100`, clippy/rustfmt and `gcc binutils glibc-dev`, so every Rust repo stops repackaging them.
Budget: +347 MB compressed over `node-dev` (434 MB measured here for the whole image, 1 206 MiB installed in
71 packages). Smoke: `cargo --version`, `cargo clippy --version`, `cargo fmt --version`, `cargo metadata` on a
mounted workspace, and `! command -v python3`. Not edited here: that repository has its own owner.
