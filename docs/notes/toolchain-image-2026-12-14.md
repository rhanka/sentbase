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

## Known breach, outside this branch's scope

The admission register enumerates every pin of `tools/Dockerfile.pins`, so one added pin drifts two committed
artefacts. Measured on this branch, and green on the stashed baseline:

- `make test-admission`: 1 failed / 339 passed — `tests/admission/register.test.ts:322` expects 37 distinct
  digests (now 38) and line 323 expects 4 pins (now 5).
- `make check-admission-offline`: exit 2 (`exit 0` on the baseline) — no `admission/evidence/images/<digest>.json`
  for `ghcr.io/rhanka/base/node-dev` and `admission/verdicts.json` + `REPORT.md` are stale.

Follow-up, in that order: `make admission-scan IMAGES=ghcr.io/rhanka/base/node-dev` (network), then
`make admission-verdicts`, then the two literals in the register test. Necessary before any PR.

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
