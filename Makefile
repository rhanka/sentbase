SHELL := /bin/bash

# OpenDB workflow targets (sentropic harness, see rules/MASTER.md). Every target
# has a `## comment` consumed by `make help`. Run targets from the root of the
# checkout or of a `tmp/<slug>` worktree: `make <target>`.

WORKTREE := $(CURDIR)
ENV ?= test-harness-adopt
CARGO    := cargo
GIT      := git -C $(WORKTREE)
NPM      := npm
NODE_BIN := $(WORKTREE)/target/debug/opendb-node

# Preserve command-line dollars as data, including Make function syntax. This must come before the
# first `$(shell ...)` of this file: GNU make 4.4 also hands exported variables to `$(shell ...)`,
# so a command-line `MSG` still recursive here would have `$(shell touch ...)` in a commit message
# run at parse time. Simply expanded from `$(value ...)`, the message reaches commit.sh untouched.
override export MSG := $(value MSG)

# The toolchain base is the hardened image pinned in tools/Dockerfile.pins (ghcr.io/rhanka/base,
# apko + Wolfi, Node 26 built in, no Python interpreter or package); `toolchain` adds Rust, clippy,
# rustfmt and the CLI tools the base lacks (make, GNU grep) as Wolfi packages. docker follows the
# ambient context (`docker context use kiri`), never a --context flag.
NODEDEV_IMAGE := $(shell awk '/^FROM .* AS nodedev$$/ { print $$2 }' tools/Dockerfile.pins)
MUSL_IMAGE := $(shell awk '/^FROM .* AS musl$$/ { print $$2 }' tools/Dockerfile.pins)
ACTIONLINT_IMAGE := $(shell awk '/^FROM .* AS actionlint$$/ { print $$2 }' tools/Dockerfile.pins)
export BUILDX_CONFIG := $(WORKTREE)/tmp/toolchain/buildx
# Rust from Wolfi is one package for rustc, cargo, clippy and rustfmt (cmd:cargo-clippy,
# cmd:cargo-fmt); gcc, binutils and glibc-dev are only there to link (ring, build scripts); make is
# what `make vitest` and `make test-workflow` spawn inside the container (tools/workflow.test.mjs,
# tests/tools/makefile-paths.test.ts); grep is GNU grep because the audit targets pass `--include`,
# which the base's busybox grep does not know. openssl provides the CLI the startup-bind
# integration test spawns to generate fresh peer TLS material inside this container. Each of
# these seven direct packages carries an exact version, so none of them resolves live; the
# Wolfi packages they pull in transitively are not pinned and still resolve at build time, so
# two builds under one tag can differ there. Wolfi is rolling and prunes old builds, so a
# dropped version fails `apk add` instead of installing something else, and that failure is
# the bump signal. No rustup, no Python interpreter or package — the 11 `.py` files in the
# image are node-gyp's gyp scripts shipped inside npm. Bump procedure:
# docs/notes/toolchain-image-2026-12-14.md, "Pinned inputs, the rolling Wolfi repository".
TOOLCHAIN_APK := rust-1.100=1.100.1-r1 gcc=16.2.0-r5 binutils=2.47-r4 glibc-dev=2.44-r25 make=4.4.1-r14 grep=3.12-r12 openssl=3.6.5-r10
# The toolchain image has no Dockerfile of its own: TOOLCHAIN_RECIPE is its definition, written on
# one line with `\n` between the Dockerfile lines, and the tag hashes that definition — the
# `nodedev` digest, every apk package and version, the recipe lines — plus this repo's
# rust-toolchain.toml. Any edit to one of those inputs changes the tag, so the `docker image
# inspect` shortcut in `toolchain` cannot keep an image the recipe no longer produces while a fresh
# checkout builds another one under the same tag.
TOOLCHAIN_RECIPE := FROM $(NODEDEV_IMAGE)\nUSER root\nRUN apk add --no-cache $(TOOLCHAIN_APK) && rm -rf /var/cache/apk/*\nUSER 65532:65532
TOOLCHAIN_IMAGE := sentbase-toolchain:v1-$(shell { printf '%s' '$(TOOLCHAIN_RECIPE)'; cat rust-toolchain.toml; } | sha256sum | cut -c1-16)
DOCKER_RUN = docker run --rm --init --user "$$(id -u):$$(id -g)" \
	-v "$(WORKTREE):/workspace" -w /workspace -e HOME=/tmp \
	-e CARGO_HOME=/workspace/tmp/toolchain/target/cargo \
	-e npm_config_cache=/workspace/tmp/toolchain/npm
TOOLCHAIN_RUN = $(DOCKER_RUN) $(TOOLCHAIN_IMAGE)
# The admission status records the commit it was computed for; the image receipt compares it to GITHUB_SHA.
ADMISSION_RUN = $(DOCKER_RUN) -e GITHUB_SHA $(TOOLCHAIN_IMAGE)

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show available targets
	@echo "OpenDB Makefile — drumbeat-friendly workflow targets"
	@echo ""
	@echo "  Quality:"
	@grep -E '^[a-zA-Z0-9_.-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; /Quality/ {next} /Build|Test|Lint|Check/ {printf "    \033[32m%-22s\033[0m %s\n", $$1, $$2}'
	@echo "  Git workflow:"
	@grep -E '^[a-zA-Z0-9_.-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; /Git|Commit|Push|Ship|Status/ {printf "    \033[32m%-22s\033[0m %s\n", $$1, $$2}'
	@echo "  POC / smoke:"
	@grep -E '^[a-zA-Z0-9_.-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; /POC|Smoke|Probe|Bench/ {printf "    \033[32m%-22s\033[0m %s\n", $$1, $$2}'
	@echo "  DB workflow:"
	@grep -E '^[a-zA-Z0-9_.-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; /DB|Query|opendb/ {printf "    \033[32m%-22s\033[0m %s\n", $$1, $$2}'
	@echo "  Audit:"
	@grep -E '^[a-zA-Z0-9_.-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; /Audit|sentropic|grep|cloc/ {printf "    \033[32m%-22s\033[0m %s\n", $$1, $$2}'

# ----- Build / Test / Lint / Check ------------------------------------------

# The packages, the pins and the tag inputs are declared with the base images at the top of this
# file; the build below pipes exactly the recipe the tag was hashed from.

.PHONY: toolchain npm-ci
toolchain: ## Build the pinned Rust + Node toolchain (Docker is the only host toolchain)
	@mkdir -p "$(WORKTREE)/tmp/toolchain/target/cargo" "$(WORKTREE)/tmp/toolchain/npm"
	@docker image inspect $(TOOLCHAIN_IMAGE) >/dev/null 2>&1 || \
	printf '%b\n' '$(TOOLCHAIN_RECIPE)' | docker build -t $(TOOLCHAIN_IMAGE) -

# CI runs every make job with `permissions: contents: read`, `persist-credentials: false` and no
# registry login, so the base image must be readable with no credential at all. Two unauthenticated
# calls to the GHCR registry API: an anonymous pull token, then a manifest HEAD carrying that token.
# The token is fed to curl through stdin (`-H @-`): it is never printed, never an argument of the
# command, never exported, and the only line the target writes is the repository, digest and status.
.PHONY: check-base-pull
check-base-pull: ## Check: the toolchain base is anonymously pullable from GHCR (CI logs in to nothing)
	@set -eu; ref='$(NODEDEV_IMAGE)'; repo="$${ref#ghcr.io/}"; repo="$${repo%@*}"; \
	  case "$$ref" in ghcr.io/*@sha256:*) ;; *) echo "not a ghcr.io digest pin: $$ref" >&2; exit 1 ;; esac; \
	  digest="sha256:$${ref##*@sha256:}"; \
	  token="$$(curl -fsS "https://ghcr.io/token?scope=repository:$$repo:pull" | sed -n 's/.*"token":"\([^"]\{1,\}\)".*/\1/p')"; \
	  test -n "$$token" || { echo "GHCR refused an anonymous pull token for $$repo" >&2; exit 1; }; \
	  code="$$(printf 'Authorization: Bearer %s\n' "$$token" | curl -sS -o /dev/null -w '%{http_code}' --head \
	    -H @- -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json' \
	    "https://ghcr.io/v2/$$repo/manifests/$$digest")"; \
	  test "$$code" = 200 || { echo "anonymous manifest HEAD for $$repo@$$digest returned $$code" >&2; exit 1; }; \
	  echo "ghcr anonymous pull: $$repo@$$digest -> HTTP $$code"

npm-ci: toolchain ## Install locked Node dependencies, including dev dependencies, in Docker
	$(TOOLCHAIN_RUN) $(NPM) ci --include=dev

.PHONY: npm-install npm-audit
npm-install: toolchain ## Build: add or bump a Node dependency in Docker (NPM_LIB="pkg@x.y.z", NPM_DEV=1 for dev)
	@if [ -z "$(NPM_LIB)" ]; then echo 'NPM_LIB is required: make npm-install NPM_LIB="pkg@x.y.z"'; exit 1; fi
	$(TOOLCHAIN_RUN) $(NPM) install --save-exact $(if $(NPM_DEV),--save-dev,) $(NPM_LIB)

npm-audit: npm-ci ## Check: npm audit of the locked dependency graph (fails on high or critical)
	$(TOOLCHAIN_RUN) $(NPM) audit --audit-level=high

# cargo-audit is installed fresh on every run (exact version, --locked) inside a throwaway container.
# Nothing from the checkout is executed: only Cargo.lock is mounted, read-only, and the binary, the
# registry cache and the RustSec database live in the container's /tmp, discarded with --rm.
CARGO_AUDIT_VERSION := 0.23.0

.PHONY: cargo-audit
cargo-audit: toolchain ## Check: RustSec audit of Cargo.lock (fails on vulnerabilities)
	docker run --rm --init --user "$$(id -u):$$(id -g)" -e HOME=/tmp -e CARGO_HOME=/tmp/cargo \
	  -v "$(WORKTREE)/Cargo.lock:/audit/Cargo.lock:ro" -w /tmp $(TOOLCHAIN_IMAGE) \
	  sh -ec 'cargo install --quiet --locked --root /tmp/audit cargo-audit --version $(CARGO_AUDIT_VERSION); \
	    exec /tmp/audit/bin/cargo-audit audit --file /audit/Cargo.lock --db /tmp/advisory-db'

.PHONY: cargo-update
cargo-update: toolchain ## Build: update locked Cargo dependencies in Docker (CRATES="-p pkg --precise x.y.z")
	@if [ -z "$(CRATES)" ]; then echo 'CRATES is required: make cargo-update CRATES="-p pkg"'; exit 1; fi
	$(TOOLCHAIN_RUN) $(CARGO) update $(CRATES)

.PHONY: build
build: toolchain ## Build the full Rust workspace
	$(TOOLCHAIN_RUN) $(CARGO) build --workspace --locked

.PHONY: build-release
build-release: toolchain ## Build the Rust workspace in release mode
	$(TOOLCHAIN_RUN) env OPENDB_SHIPPING_BUILD=1 $(CARGO) build --workspace --release --locked

.PHONY: test-release-forward-gates
test-release-forward-gates: toolchain npm-ci ## Check both forward flags against the release executable
	$(TOOLCHAIN_RUN) env OPENDB_SHIPPING_BUILD=1 $(CARGO) build -p opendb-node --release --locked
	$(TOOLCHAIN_RUN) bash -ec '\
	  test_dir=$$(mktemp -d); trap "rm -r \"$$test_dir\"" EXIT; \
	  verifier_file="$$test_dir/verifiers.json"; \
	  printf '\''[{"user":"opendb","password_b64":"%s"}]'\'' "$$(printf '\''%s'\'' "forward-gate-password" | base64 -w0)" | \
	    VERIFIER_OUT="$$verifier_file" node --import tsx tools/pgwire-verifier-cli.ts >/dev/null; \
	  for flag in OPENDB_FORWARD_WRITES OPENDB_TEST_FORWARD_WRITES; do \
	    if message=$$(timeout 10s env OPENDB_FORWARD_WRITES=off OPENDB_TEST_FORWARD_WRITES=off "$$flag=on" \
	      target/release/opendb-node --node-id 0 --data-dir "$$test_dir/data" --pgwire-verifier-file "$$verifier_file" 2>&1); then exit 1; fi; \
	    printf "%s\n" "$$message"; printf "%s\n" "$$message" | grep -Fq "$$flag"; \
	    test ! -e "$$test_dir/data"; \
	  done'

.PHONY: test-shipping-forward-matrix
test-shipping-forward-matrix: toolchain ## Run the shipping forward matrix scaffold on the release opendb-node artifact (BR11k2-EX11)
	$(TOOLCHAIN_RUN) env OPENDB_SHIPPING_BUILD=1 $(CARGO) build -p opendb-node --release --locked
	$(TOOLCHAIN_RUN) bash -ec 'env OPENDB_SHIPPING_BIN=$$PWD/target/release/opendb-node $(CARGO) test -p opendb-node --locked --test forward_shipping_matrix -- --nocapture'

.PHONY: test-release-fixture-rejection
test-release-fixture-rejection: toolchain ## Verify release refuses the forwarding fixture in the feature-owning crate and in the node
	$(TOOLCHAIN_RUN) bash -ec '\
	  for package in opendb-consensus opendb-node; do \
	    for variant in plain release-debug-assertions; do \
	      debug_assertions=; \
	      if [ "$$variant" = release-debug-assertions ]; then debug_assertions=CARGO_PROFILE_RELEASE_DEBUG_ASSERTIONS=true; fi; \
	      if message=$$(env -u OPENDB_SHIPPING_BUILD $$debug_assertions $(CARGO) check -p "$$package" --release --locked --features test-forward-auth 2>&1); then \
	        printf "%s\n" "$$message"; printf "release build accepted test-forward-auth: %s ($$variant)\n" "$$package" >&2; exit 1; \
	      fi; \
	      printf "%s\n" "$$message"; printf "%s\n" "$$message" | grep -Fq "a release build cannot enable test-forward-auth"; \
	    done; \
	  done'

.PHONY: test-release-snapshot-path
test-release-snapshot-path: toolchain npm-ci ## Run 11h/11i release-profile internal tests (real TLS) + shipping-binary refusal (BR11h-EX1, BR11i-EX3)
	$(TOOLCHAIN_RUN) env OPENDB_SHIPPING_BUILD=1 $(CARGO) test -p opendb-consensus --release --locked --lib -- peer_tls_11h_tests
	$(TOOLCHAIN_RUN) env OPENDB_SHIPPING_BUILD=1 $(CARGO) test -p opendb-consensus --release --locked --lib -- not_leader_retry::clock_tests
	$(TOOLCHAIN_RUN) env OPENDB_SHIPPING_BUILD=1 $(CARGO) test -p opendb-consensus --release --locked --lib -- forward::tls_transport_tests
	$(TOOLCHAIN_RUN) env OPENDB_SHIPPING_BUILD=1 $(CARGO) test -p opendb-consensus --release --locked --lib -- peer_tls_11i_tests
	$(TOOLCHAIN_RUN) env OPENDB_SHIPPING_BUILD=1 $(CARGO) build -p opendb-node --release --locked
	$(TOOLCHAIN_RUN) bash -ec '\
	  test_dir=$$(mktemp -d); trap "rm -r \"$$test_dir\"" EXIT; \
	  verifier_file="$$test_dir/verifiers.json"; \
	  printf '\''[{"user":"opendb","password_b64":"%s"}]'\'' "$$(printf '\''%s'\'' "snapshot-gate-password" | base64 -w0)" | \
	    VERIFIER_OUT="$$verifier_file" node --import tsx tools/pgwire-verifier-cli.ts >/dev/null; \
	  for pair in \
	    "OPENDB_RAFT_SNAPSHOTS:OPENDB_RAFT_SNAPSHOTS=on is accepted only in Raft mode with OPENDB_PEER_TLS_MODE=strict, or in a fixture build with OPENDB_TEST_RAFT_SNAPSHOTS=on; found OPENDB_PEER_TLS_MODE=unset, node mode=standalone" \
	    "OPENDB_TEST_RAFT_SNAPSHOTS:OPENDB_TEST_RAFT_SNAPSHOTS requires a test-forward-auth fixture build"; do \
	    flag=$${pair%%:*}; expected=$${pair#*:}; \
	    if message=$$(timeout 10s env OPENDB_RAFT_SNAPSHOTS=off OPENDB_TEST_RAFT_SNAPSHOTS=off "$$flag=on" \
	      target/release/opendb-node --node-id 0 --data-dir "$$test_dir/data" --pgwire-verifier-file "$$verifier_file" 2>&1); then exit 1; fi; \
	    printf "%s\n" "$$message"; printf "%s\n" "$$message" | grep -Fq "$$expected"; \
	    test ! -e "$$test_dir/data"; \
	  done'

.PHONY: build-test-forward
build-test-forward: toolchain ## Build with the test-forward-auth fixture feature (ODB-RAFT-08 BR08-EX2)
	$(TOOLCHAIN_RUN) $(CARGO) build --workspace --locked --features test-forward-auth

.PHONY: test-test-forward
test-test-forward: toolchain ## Run workspace tests with the test-forward-auth fixture feature (ODB-RAFT-08 BR08-EX2)
	$(TOOLCHAIN_RUN) $(CARGO) test --workspace --locked --features test-forward-auth $(FORWARD_TEST_ARGS)

.PHONY: test
test: toolchain ## Run the full cargo test workspace
	$(TOOLCHAIN_RUN) $(CARGO) test --workspace --locked

.PHONY: test-storage
test-storage: toolchain ## Run cargo tests for opendb-storage only
	$(TOOLCHAIN_RUN) $(CARGO) test -p opendb-storage --locked

.PHONY: test-sql
test-sql: toolchain ## Run cargo tests for opendb-sql only
	$(TOOLCHAIN_RUN) $(CARGO) test -p opendb-sql --locked

.PHONY: test-node
test-node: toolchain ## Run cargo tests for opendb-node only
	$(TOOLCHAIN_RUN) $(CARGO) test -p opendb-node --locked

# BR01-EX1: the pgwire SCRAM and TLS crates are already locked. Refresh only the
# opendb-node entry offline (no network, no other resolution), then prove the whole
# lockfile still differs from LOCK_BASE by nothing but the five declared edges.
export LOCK_BASE ?= HEAD
.PHONY: pgwire-lock
pgwire-lock: toolchain ## Check: refresh the opendb-node lock entry offline, then guard the whole lockfile
	$(TOOLCHAIN_RUN) $(CARGO) check -p opendb-node --offline
	$(DOCKER_RUN) -v "$$($(GIT) rev-parse --path-format=absolute --git-common-dir):$$($(GIT) rev-parse --path-format=absolute --git-common-dir):ro" \
	  -e LOCK_BASE $(TOOLCHAIN_IMAGE) node tools/check-pgwire-lock.mjs

# BR01-EX2: the operator entry point of the verifier generator. The login records
# arrive on private stdin and the output path as VERIFIER_OUT, so no credential
# reaches argv, and the CLI publishes the whole document at a fresh 0600 path.
# Only the worktree is mounted, so a path under it is rewritten to the mount.
VERIFIER_OUT ?=
VERIFIER_ITERATIONS ?= 4096
VERIFIER_OUT_MOUNT = $(patsubst $(WORKTREE)/%,/workspace/%,$(VERIFIER_OUT))
.PHONY: pgwire-verifier
pgwire-verifier: npm-ci ## Check: provision a pgwire verifier file from private stdin (VERIFIER_OUT=<path>, VERIFIER_ITERATIONS=4096)
	@test -n "$(VERIFIER_OUT)" || { echo 'pgwire-verifier requires VERIFIER_OUT' >&2; exit 3; }
	$(DOCKER_RUN) -i -e "VERIFIER_OUT=$(VERIFIER_OUT_MOUNT)" -e "VERIFIER_ITERATIONS=$(VERIFIER_ITERATIONS)" \
	  $(TOOLCHAIN_IMAGE) sh -ec 'exec node --import tsx tools/pgwire-verifier-cli.ts'

.PHONY: fmt
fmt: toolchain ## Apply rustfmt to the whole workspace
	$(TOOLCHAIN_RUN) $(CARGO) fmt --all

.PHONY: fmt-check
fmt-check: toolchain ## Verify rustfmt has nothing to change
	$(TOOLCHAIN_RUN) $(CARGO) fmt --all -- --check

.PHONY: clippy
clippy: toolchain ## Run cargo clippy with -D warnings on the workspace
	$(TOOLCHAIN_RUN) $(CARGO) clippy --workspace --all-targets --locked -- -D warnings

.PHONY: lint
lint: fmt-check clippy ## fmt-check + clippy

.PHONY: check-ci
check-ci: ## Check GitHub Actions syntax and expressions with pinned actionlint
	docker run --rm --user "$$(id -u):$$(id -g)" -v "$(WORKTREE):/workspace:ro" \
	  -w /workspace $(ACTIONLINT_IMAGE) -color .github/workflows/ci.yml

.PHONY: check-ts
check-ts: npm-ci ## TypeScript typecheck (npm run check:ts)
	$(TOOLCHAIN_RUN) $(NPM) run check:ts

.PHONY: check-no-python
check-no-python: npm-ci ## Verify no Python file leaked into the repo
	$(TOOLCHAIN_RUN) $(NPM) run check:no-python

# Reused from tools/cnpg-lab/versions.json (PostgreSQL License, CI-only test container, §8).
L03_PG_IMAGE := docker.io/library/postgres:16-alpine@sha256:9d9e487c1bd6413c52ccb3c02f46c8e37fa1e1d1a32a84519eb4e68d0ad1da30

.PHONY: test-oauth-contract
test-oauth-contract: npm-ci ## Test the oauth contract suite against a digest-pinned PostgreSQL 16 container
	@set -euo pipefail; \
	  if [ -n "$${L03_PG_URL:-}" ]; then \
	    $(DOCKER_RUN) --network host -e L03_PG_URL -e L03_PG_ADMIN_URL -e L03_LOTC_ONLY $(TOOLCHAIN_IMAGE) \
	      sh -ec 'exec npx vitest run --config packages/sentbase-oauth-contract/vitest.pg.config.ts --maxWorkers=2 $(L03_PG_FILTER)'; \
	  else \
	    run_id="l03pg-$$$$"; net="$$run_id-net"; ctr="$$run_id-db"; \
	    trap 'docker rm -f "$$ctr" >/dev/null 2>&1 || true; docker network rm "$$net" >/dev/null 2>&1 || true' EXIT; \
	    docker network create "$$net" >/dev/null; \
	    docker run -d --name "$$ctr" --network "$$net" \
	      -e POSTGRES_USER=l03 -e POSTGRES_PASSWORD=l03 -e POSTGRES_DB=l03 \
	      $(L03_PG_IMAGE) -c max_connections=100 >/dev/null; \
	    for i in $$(seq 1 60); do \
	      if docker exec "$$ctr" pg_isready -h 127.0.0.1 -U l03 -d l03 >/dev/null 2>&1; then break; fi; \
	      sleep 0.5; \
	    done; \
	    docker exec "$$ctr" pg_isready -h 127.0.0.1 -U l03 -d l03 >/dev/null; \
	    pg_url="postgres://l03:l03@$$ctr:5432/l03"; \
	    $(DOCKER_RUN) --network "$$net" -e L03_PG_URL="$$pg_url" -e L03_PG_ADMIN_URL="$$pg_url" -e L03_LOTC_ONLY $(TOOLCHAIN_IMAGE) \
	      sh -ec 'exec npx vitest run --config packages/sentbase-oauth-contract/vitest.pg.config.ts --maxWorkers=2 $(L03_PG_FILTER)'; \
	  fi

.PHONY: pack-oauth-contract
pack-oauth-contract: npm-ci ## Pack @sentropic/sentbase-oauth-contract, verify tarball and consumer imports
	$(TOOLCHAIN_RUN) node packages/sentbase-oauth-contract/tools/pack-check.mjs

.PHONY: check-manifests
check-manifests: npm-ci ## Validate Kubernetes manifests
	$(TOOLCHAIN_RUN) $(NPM) run check:manifests

.PHONY: vitest
vitest: npm-ci build ## Run all vitest suites (npm test), including SQL parity's Cargo subprocess
	$(TOOLCHAIN_RUN) $(NPM) test $(if $(MAXWORKERS),-- --maxWorkers=$(MAXWORKERS),)

# ----- Admission register (DESIGN-LOT-0.2.r2 §5) -----------------------------

.PHONY: sbom sbom-licence-overlay admission-scan admission-verdicts
.PHONY: check-admission check-admission-offline test-admission check-binary-pins protection-probe
sbom: npm-ci ## Admission: regenerate the committed npm and cargo SBOMs (CycloneDX 1.6)
	$(TOOLCHAIN_RUN) node_modules/.bin/tsx tools/admission/sbom.ts

sbom-licence-overlay: npm-ci ## Admission: propose npm-licences.json entries from a verified node_modules
	$(TOOLCHAIN_RUN) node_modules/.bin/tsx tools/admission/sbom.ts --overlay

export IMAGES RESCAN KEEP
admission-scan: npm-ci ## Admission: refresh per-digest image and artifact evidence (IMAGES=regex RESCAN=1 KEEP=1)
	ADMISSION_WORK="$(WORKTREE)" TOOLCHAIN_IMAGE="$(TOOLCHAIN_IMAGE)" sh tools/admission/scan.sh

admission-verdicts: npm-ci ## Admission: recompute verdicts.json and REPORT.md
	$(TOOLCHAIN_RUN) node_modules/.bin/tsx tools/admission/verdicts.ts

check-admission-offline: npm-ci ## Admission: verify the register with no network, no cargo and no docker
	$(ADMISSION_RUN) node_modules/.bin/tsx tools/admission/check.ts --offline

check-admission: npm-ci ## Admission: verify the register and its SBOM inputs (cargo metadata)
	$(ADMISSION_RUN) node_modules/.bin/tsx tools/admission/check.ts

test-admission: npm-ci ## Admission: run the register unit tests only (tests/admission)
	$(TOOLCHAIN_RUN) node_modules/.bin/vitest run tests/admission $(if $(MAXWORKERS),--maxWorkers=$(MAXWORKERS),)

# The only admission target that reaches the network, and only for the pin step: it resolves each
# `checksumSource` of tools/admission/binaries.json and refuses a pin the publisher does not confirm.
# Deliberately outside `make check`, so no other gate depends on the network.
check-binary-pins: npm-ci ## Admission: verify every binary pin against its publisher checksum source (network)
	$(TOOLCHAIN_RUN) node_modules/.bin/tsx tools/admission/binary-pins.ts

export PROVIDER REGION ENDPOINT BUCKET ROLE OUT REQUIRE_SSE ALLOW_RETAINED_WRITE
protection-probe: npm-ci ## Admission: probe a bucket for server-side protection (PROVIDER= REGION= BUCKET= ROLE= OUT=)
	@test -n "$$PROVIDER" -a -n "$$BUCKET" -a -n "$$ROLE" -a -n "$$OUT" || \
	  { echo 'protection-probe requires PROVIDER, BUCKET, ROLE and OUT' >&2; exit 3; }
	@case "$$OUT" in /*) ;; *) echo 'OUT must be an absolute path outside the checkout' >&2; exit 3 ;; esac
	@out_real="$$(realpath -m "$$OUT")"; \
	  toplevel="$$($(GIT) rev-parse --show-toplevel)"; \
	  common_root="$$(dirname "$$($(GIT) rev-parse --path-format=absolute --git-common-dir)")"; \
	  case "$$out_real" in \
	    "$$toplevel"|"$$toplevel"/*|"$$common_root"|"$$common_root"/*) \
	      echo "OUT must be outside $$toplevel and $$common_root" >&2; exit 3 ;; \
	  esac; \
	  $(DOCKER_RUN) -e PROVIDER -e REGION -e ENDPOINT -e BUCKET -e ROLE -e OUT="$$out_real" -e REQUIRE_SSE \
	    -e ALLOW_RETAINED_WRITE -e SENTBASE_COMMIT="$$($(GIT) rev-parse HEAD)" \
	    -e SENTBASE_PROBE_ACCESS_KEY_ID -e SENTBASE_PROBE_SECRET_ACCESS_KEY \
	    -e SENTBASE_PROBE_SESSION_TOKEN -v "$$(dirname "$$out_real"):$$(dirname "$$out_real")" \
	    $(TOOLCHAIN_IMAGE) node_modules/.bin/tsx tools/admission/protection-probe.ts

.PHONY: test-image-receipt
test-image-receipt: toolchain ## Test image receipts against failed checks, stale SHAs and image substitution
	$(TOOLCHAIN_RUN) node --test tools/image-receipt.test.mjs

# ----- Recovery package (lot 1.0, BR10-EX1: additive targets only) ----------

.PHONY: test-recovery
test-recovery: npm-ci ## Run the sentbase-recovery vitest suites (no docker, no cluster)
	$(TOOLCHAIN_RUN) $(NPM) run test:recovery $(if $(MAXWORKERS),-- --maxWorkers=$(MAXWORKERS),)

.PHONY: lab-recovery-pin
lab-recovery-pin: npm-ci ## Record the s5cmd release URL and SHA-256 used by the recovery lab
	$(TOOLCHAIN_RUN) node --import tsx tools/recovery-lab/pin.ts

.PHONY: lab-recovery-up
lab-recovery-up: npm-ci ## Start the disposable recovery lab (local docker only)
	cd $(WORKTREE) && node --conditions=@sentropic/source --import tsx tools/recovery-lab/lab.ts up

.PHONY: lab-recovery-down
lab-recovery-down: npm-ci ## Destroy the disposable recovery lab (containers, network, volumes)
	cd $(WORKTREE) && node --conditions=@sentropic/source --import tsx tools/recovery-lab/lab.ts down

.PHONY: lab-recovery-prove
lab-recovery-prove: npm-ci ## Run the recovery scenario suite and write one receipt per scenario
	cd $(WORKTREE) && node --conditions=@sentropic/source --import tsx tools/recovery-lab/prove.ts

.PHONY: lab-recovery-drill
lab-recovery-drill: npm-ci ## Timed restore drill on a synthetic database: SIZE_GB=n (default 1)
	cd $(WORKTREE) && node --conditions=@sentropic/source --import tsx tools/recovery-lab/drill.ts --size-gb $(or $(strip $(SIZE_GB)),1)

# BR11j-EX2: ODB-RAFT-11j peer TLS lab (spec §14 lot 11j). Distinct from
# smoke-k3s and from the destructive drill. The tool refuses to run unless
# KUBECONFIG points inside this worktree and the context name matches the
# lab's own cluster; it never falls back to an existing cluster.
.PHONY: lab-peer-tls
lab-peer-tls: npm-ci ## Run the ODB-RAFT-11j peer TLS lab on a disposable k3d cluster (isolated kubeconfig)
	cd $(WORKTREE) && node --conditions=@sentropic/source --import tsx tools/peer-tls-lab/lab.ts down || true
	cd $(WORKTREE) && node --conditions=@sentropic/source --import tsx tools/peer-tls-lab/lab.ts up

.PHONY: lab-peer-tls-down
lab-peer-tls-down: npm-ci ## Tear down the ODB-RAFT-11j peer TLS lab cluster
	cd $(WORKTREE) && node --conditions=@sentropic/source --import tsx tools/peer-tls-lab/lab.ts down

.PHONY: lab-peer-tls-status
lab-peer-tls-status: npm-ci ## Check the ODB-RAFT-11j lab KUBECONFIG safety guards
	cd $(WORKTREE) && node --conditions=@sentropic/source --import tsx tools/peer-tls-lab/lab.ts status

# BR11k2-EX11: ODB-RAFT-11k-2 H6 lab collectors. These targets are conductor
# resources, not workstation builds. H6_DETACH defaults to 1 and is accepted only
# by the five long-running clock/soak commands; the launcher records PID and log per run.
H6_DETACH ?= 1
H6_NODE_VERSION ?= v26.15.0 # Must match the node stage in tools/Dockerfile.pins; lab-h6-check compares both runtimes.
H6_PROBE_IMAGE_TAG ?= opendb-h6-clock-probe:dev
H6_LAUNCH = cd $(WORKTREE) && H6_TOOLCHAIN_IMAGE="$(TOOLCHAIN_IMAGE)" H6_EXPECTED_NODE_VERSION="$(H6_NODE_VERSION)" bash tools/peer-tls-lab/h6-launch.sh
H6_STOP_LAUNCH = cd $(WORKTREE) && H6_EXPECTED_NODE_VERSION="$(H6_NODE_VERSION)" bash tools/peer-tls-lab/h6-launch.sh

.PHONY: lab-h6-image-receipt
lab-h6-image-receipt: verify-image-receipt ## Conductor-only: publish the complete authoritative H6 image verification bundle
	@set -euo pipefail; umask 077; \
	  worktree_status="$$($(GIT) status --porcelain)" || { echo 'H6 image receipt could not read git status' >&2; exit 1; }; \
	  test -z "$$worktree_status" || { echo 'H6 image receipt requires a clean candidate worktree' >&2; exit 1; }; \
	  mkdir -p "$(WORKTREE)/tmp/peer-tls-lab/h6"; \
	  actual_id="$$(docker image inspect $(IMAGE_TAG) --format '{{.Id}}')"; \
	  source_sha="$$($(GIT) rev-parse HEAD)"; \
	  $(DOCKER_RUN) -e GITHUB_REPOSITORY -e GITHUB_SHA -e GITHUB_WORKFLOW \
	    -e GITHUB_RUN_ID -e GITHUB_RUN_ATTEMPT -e CI_NEEDS \
	    -e SOURCE_SHA="$$source_sha" -e H6_IMAGE_ID="$$actual_id" \
	    $(TOOLCHAIN_IMAGE) node tools/peer-tls-lab/h6-image-receipt.mjs

.PHONY: lab-h6-preflight lab-h6-provision lab-h6-owner-action lab-h6-status lab-h6-stop lab-h6-cleanup
lab-h6-preflight: npm-ci ## Check the isolated H6 shipping cluster and record exact identities
	$(H6_LAUNCH) preflight 0
lab-h6-provision: npm-ci ## Provision matched H6 pgwire verifier/client Secrets (restart required)
	$(H6_LAUNCH) provision 0
lab-h6-owner-action: npm-ci ## Record owner suspend/pause timestamps and evidence; never executes the event
	$(H6_LAUNCH) owner-action 0
lab-h6-status: npm-ci ## Print the current H6 run checkpoints and results
	$(H6_LAUNCH) status 0
lab-h6-stop: ## Stop verified H6 process groups without npm, kubeconfig or a clean-worktree prerequisite
	$(H6_STOP_LAUNCH) stop 0
lab-h6-cleanup: npm-ci ## Delete only the H6 clock-probe DaemonSet for this run
	$(H6_LAUNCH) cleanup 0

.PHONY: lab-h6-probe-image
lab-h6-probe-image: toolchain ## Conductor-only: build the direct Linux clock probe image (H6_PROBE_IMAGE_TAG)
	@mkdir -p "$(WORKTREE)/tmp/peer-tls-lab/h6"
	@set -euo pipefail; umask 077; \
	  worktree_status="$$($(GIT) status --porcelain)" || { echo 'H6 probe build could not read git status' >&2; exit 1; }; \
	  test -z "$$worktree_status" || { echo 'H6 probe build requires a clean candidate worktree' >&2; exit 1; }; \
	  source_sha="$$($(GIT) rev-parse HEAD)"; \
	  probe_hash="$$(sha256sum "$(WORKTREE)/tools/peer-tls-lab/h6-clock-probe.c" | cut -d' ' -f1)"; \
	  toolchain_id="$$(docker image inspect "$(TOOLCHAIN_IMAGE)" --format '{{.Id}}')"; \
	  docker build \
	    --build-arg TOOLCHAIN_IMAGE="$(TOOLCHAIN_IMAGE)" \
	    --build-arg SOURCE_SHA="$$source_sha" \
	    --build-arg PROBE_SOURCE_SHA256="$$probe_hash" \
	    --build-arg TOOLCHAIN_IMAGE_ID="$$toolchain_id" \
	    --tag "$(H6_PROBE_IMAGE_TAG)" \
	    -f "$(WORKTREE)/tools/peer-tls-lab/Dockerfile.h6-clock-probe" \
	    "$(WORKTREE)/tools/peer-tls-lab"; \
	  probe_id="$$(docker image inspect "$(H6_PROBE_IMAGE_TAG)" --format '{{.Id}}')"; \
	  printf '{\n  "schema": 1,\n  "status": "local-build-distributed-digest-required",\n  "sourceSha": "%s",\n  "probeSourceSha256": "%s",\n  "toolchainImageId": "%s",\n  "localImageId": "%s",\n  "probeImage": ""\n}\n' \
	    "$$source_sha" "$$probe_hash" "$$toolchain_id" "$$probe_id" \
	    > "$(WORKTREE)/tmp/peer-tls-lab/h6/probe-build-receipt.json"; \
	  docker image inspect "$(H6_PROBE_IMAGE_TAG)" --format '{{.Id}}' \
	    > "$(WORKTREE)/tmp/peer-tls-lab/h6/probe-image-id"; \
	  docker image inspect "$(H6_PROBE_IMAGE_TAG)" \
	    > "$(WORKTREE)/tmp/peer-tls-lab/h6/probe-image-inspect.json"

.PHONY: lab-h6-probe-receipt
lab-h6-probe-receipt: toolchain ## Conductor-only: pull the exact probe digest and finalize its source-bound receipt
	@set -euo pipefail; umask 077; \
	  test -n "$(H6_PROBE_IMAGE)" || { echo 'H6_PROBE_IMAGE is required' >&2; exit 1; }; \
	  case "$(H6_PROBE_IMAGE)" in *@sha256:*) ;; *) echo 'H6_PROBE_IMAGE must be digest-pinned' >&2; exit 1 ;; esac; \
	  worktree_status="$$($(GIT) status --porcelain)" || { echo 'H6 probe receipt could not read git status' >&2; exit 1; }; \
	  test -z "$$worktree_status" || { echo 'H6 probe receipt requires a clean candidate worktree' >&2; exit 1; }; \
	  source_sha="$$($(GIT) rev-parse HEAD)"; \
	  toolchain_id="$$(docker image inspect "$(TOOLCHAIN_IMAGE)" --format '{{.Id}}')"; \
	  docker pull "$(H6_PROBE_IMAGE)"; \
	  distributed_tmp="$$(mktemp "$(WORKTREE)/tmp/peer-tls-lab/h6/.probe-distributed.XXXXXX")"; \
	  docker image inspect "$(H6_PROBE_IMAGE)" > "$$distributed_tmp"; \
	  mv "$$distributed_tmp" "$(WORKTREE)/tmp/peer-tls-lab/h6/probe-distributed-inspect.json"; \
	  $(TOOLCHAIN_RUN) env H6_SOURCE_SHA="$$source_sha" H6_TOOLCHAIN_IMAGE_ID="$$toolchain_id" \
	    H6_PROBE_IMAGE="$(H6_PROBE_IMAGE)" node tools/peer-tls-lab/h6-probe-receipt.mjs

.PHONY: lab-h6-check
lab-h6-check: npm-ci ## Conductor-only: static JS/shell/C syntax checks for the unexecuted H6 collector
	@test "$$(node --version)" = "$(H6_NODE_VERSION)" || { echo 'host Node does not match H6_NODE_VERSION' >&2; exit 1; }
	@test "$$($(TOOLCHAIN_RUN) node --version)" = "$(H6_NODE_VERSION)" || { echo 'toolchain Node does not match H6_NODE_VERSION' >&2; exit 1; }
	$(TOOLCHAIN_RUN) node --check tools/peer-tls-lab/h6-common.mjs \
	  && $(TOOLCHAIN_RUN) node --check tools/peer-tls-lab/h6-clock.mjs \
	  && $(TOOLCHAIN_RUN) node --check tools/peer-tls-lab/h6-soak.mjs \
	  && $(TOOLCHAIN_RUN) node --check tools/peer-tls-lab/h6-lab.mjs \
	  && $(TOOLCHAIN_RUN) node --check tools/peer-tls-lab/h6-process.mjs \
	  && $(TOOLCHAIN_RUN) node --check tools/peer-tls-lab/h6-stop.mjs \
	  && $(TOOLCHAIN_RUN) node --check tools/peer-tls-lab/h6-probe-receipt.mjs \
	  && $(TOOLCHAIN_RUN) node --check tools/peer-tls-lab/h6-image-receipt.mjs
	bash -n $(WORKTREE)/tools/peer-tls-lab/h6-launch.sh
	$(TOOLCHAIN_RUN) node --conditions=@sentropic/source --import tsx --input-type=module \
	  -e 'await Promise.all([import("./tools/peer-tls-lab/h6-common.mjs"), import("./tools/peer-tls-lab/h6-clock.mjs"), import("./tools/peer-tls-lab/h6-soak.mjs"), import("./tools/peer-tls-lab/h6-process.mjs")])'
	$(TOOLCHAIN_RUN) gcc -fsyntax-only -Wall -Wextra -Werror \
	  tools/peer-tls-lab/h6-clock-probe.c

.PHONY: lab-h6-clock-rate lab-h6-clock-watch lab-h6-soak lab-h6-soak-watch lab-h6-suspend-watch
lab-h6-clock-rate: npm-ci ## Conductor: sample independent Linux clocks for at least one hour
	$(H6_LAUNCH) clock-rate $(H6_DETACH)
lab-h6-clock-watch: npm-ci ## Owner diagnostic: record clocks during suspend/pause; not a pass
	$(H6_LAUNCH) clock-watch $(H6_DETACH)
lab-h6-soak: npm-ci ## Conductor: 24 h mixed local/forwarded writes with exact row comparison
	$(H6_LAUNCH) soak $(H6_DETACH)
lab-h6-soak-watch: npm-ci ## Owner diagnostic: record writes during suspend/pause; not a pass
	$(H6_LAUNCH) soak-watch $(H6_DETACH)
lab-h6-suspend-watch: npm-ci ## Owner-only combined clock/write recording for suspend or hypervisor pause
	$(H6_LAUNCH) suspend-watch $(H6_DETACH)

.PHONY: check
check: lint test test-release-fixture-rejection check-ts check-no-python check-manifests vitest test-recovery test-image-receipt test-attribution test-workflow check-license check-image-inputs test-image-inputs check-admission check-ci scope-check ## Full check pipeline

.PHONY: check-license
check-license: toolchain ## Check every workspace package and the npm manifest declare MIT
	@mkdir -p tmp/ci
	@$(TOOLCHAIN_RUN) cargo metadata --no-deps --locked --format-version 1 > tmp/ci/license-metadata.json
	@$(TOOLCHAIN_RUN) node -e 'const fs = require("node:fs"); const m = JSON.parse(fs.readFileSync("tmp/ci/license-metadata.json")); if (!m.packages.length || m.packages.some(p => p.license !== "MIT") || require("./package.json").license !== "MIT") process.exit(1); console.log("license: MIT (" + m.packages.length + " Cargo packages and npm)");'

# ----- Git workflow ---------------------------------------------------------

.PHONY: status
status: ## Show git status + recent log
	$(GIT) status --short
	@echo "---"
	$(GIT) log --oneline -10

.PHONY: hooks
hooks: ## Git: install the commit-msg attribution guards (h2a strip guard chained to .githooks, or .githooks alone)
	@sh tools/install-hooks.sh

export ATTRIBUTION_RANGE ?= HEAD
.PHONY: check-attribution
check-attribution: ## Check: refuse AI/agent attribution in commits (ATTRIBUTION_RANGE=origin/main..HEAD)
	@sh tools/check-attribution.sh "$$ATTRIBUTION_RANGE"

.PHONY: test-attribution
test-attribution: toolchain ## Test attribution markers, identities and inspection errors
	$(TOOLCHAIN_RUN) node --test tools/check-attribution.test.mjs

.PHONY: ci-source
ci-source: ## Check: record the checked-out SHA after a successful CI gate
	@printf 'sha=%s\n' "$$($(GIT) rev-parse HEAD)" >> "$${GITHUB_OUTPUT:?GITHUB_OUTPUT is required}"

.PHONY: harness-tool scope-check
harness-tool: toolchain ## Install the exact harness CLI/API in the isolated tooling cache
	@$(TOOLCHAIN_RUN) sh -ec 'node -e '\''if (require("./tmp/toolchain/harness/node_modules/@sentropic/harness/package.json").version !== "0.4.0") process.exit(1)'\'' 2>/dev/null || npm install --prefix tmp/toolchain/harness --no-package-lock --ignore-scripts --no-save @sentropic/harness@0.4.0'

export SCOPE_RANGE ?= main...HEAD
scope-check: harness-tool ## Check: branch range plus staged/unstaged/untracked against the project profile
	$(DOCKER_RUN) -v "$$($(GIT) rev-parse --path-format=absolute --git-common-dir):$$($(GIT) rev-parse --path-format=absolute --git-common-dir):ro" \
	  -e CI -e SCOPE_RANGE $(TOOLCHAIN_IMAGE) node tools/scope-check.mjs

# `MSG` is declared at the top of this file, before any `$(shell ...)`, so make never expands a
# message passed on the command line.
.PHONY: commit test-workflow
commit: $(if $(wildcard BRANCH.md),scope-check) ## Git: commit staged files with a literal single-line MSG
	@sh tools/commit.sh

test-workflow: harness-tool ## Test literal commit messages and scope failure handling
	$(TOOLCHAIN_RUN) node --test tools/workflow.test.mjs

.PHONY: check-push-attribution push
check-push-attribution: ## Check: scan the exact outgoing branch range before push
	@set -e; b="$$($(GIT) branch --show-current)"; \
	  if [ -z "$$b" ] || [ "$$b" = main ]; then echo 'Refusing detached HEAD or main'; exit 1; fi; \
	  ref="refs/remotes/origin/$$b"; \
	  if $(GIT) show-ref --verify --quiet "$$ref"; then base="$$ref"; \
	  else status=$$?; [ "$$status" -eq 1 ] || exit "$$status"; base=refs/remotes/origin/main; fi; \
	  sh tools/check-attribution.sh "$$base..HEAD"
push: check-push-attribution ## Git: push a scanned branch with an explicit refspec
	@set -e; b="$$($(GIT) branch --show-current)"; \
	  test -n "$$b" && test "$$b" != main; \
	  $(GIT) push -u origin "refs/heads/$$b:refs/heads/$$b"

.PHONY: clean-target
clean-target: ## Disk: remove this worktree's build output (target/ and tmp/toolchain)
	rm -rf -- "$(WORKTREE)/target" "$(WORKTREE)/tmp/toolchain"

.PHONY: diff
diff: ## Show uncommitted diff
	$(GIT) diff

# ----- POC smoke / benches --------------------------------------------------

.PHONY: smoke
smoke: ## Run the sentropic POC smoke (POC = end-to-end Drizzle probe matrix)
	cd $(WORKTREE) && $(NPM) run poc:sentropic:smoke

.PHONY: smoke-real
smoke-real: ## Sprint 15.E corrective: rejoue 8 vraies requêtes sentropic
	cd $(WORKTREE) && $(NPM) run poc:sentropic:real

.PHONY: poc-migrate
poc-migrate: ## Sprint 18.A: rejoue les 27 migrations Drizzle sentropic contre opendb-node
	cd $(WORKTREE) && $(NPM) run poc:sentropic:migrate

.PHONY: poc-seed
poc-seed: ## Sprint 18.B: migrations + seed minimal Drizzle (workspaces/orgs/folders/initiatives)
	cd $(WORKTREE) && $(NPM) run poc:sentropic:seed

.PHONY: poc-http
poc-http: ## Sprint 18.C: HTTP route /api/folders bout-en-bout sur opendb-node
	cd $(WORKTREE) && $(NPM) run poc:sentropic:http

IMAGE_TAG ?= opendb-node:$(ENV)
.PHONY: check-image-inputs test-image-inputs
check-image-inputs: toolchain ## Check runtime and toolchain image pins without live package resolution
	$(TOOLCHAIN_RUN) node tools/check-image-inputs.mjs
test-image-inputs: toolchain ## Test the image-input gate against a mutable tag, an unpinned package and a moved channel
	$(TOOLCHAIN_RUN) node --test tools/check-image-inputs.test.mjs
.PHONY: image poc-image image-receipt verify-image-receipt
image: poc-image ## Build and smoke-test Dockerfile.alpine with a static musl binary
poc-image: poc-musl check-image-inputs ## Build the Alpine runtime using only its Dockerfile and binary as context
	@mkdir -p "$(WORKTREE)/tmp/ci"
	@set -o pipefail; tar -C "$(WORKTREE)" --sort=name --owner=0 --group=0 --numeric-owner \
	  --mtime='UTC 1970-01-01' -cf - Dockerfile.alpine target/x86_64-unknown-linux-musl/release/opendb-node | \
	  docker buildx build --load -t $(IMAGE_TAG) --metadata-file "$(WORKTREE)/tmp/ci/image-metadata.json" -f Dockerfile.alpine -
	@docker image inspect $(IMAGE_TAG) --format '{{.Id}}' > "$(WORKTREE)/tmp/ci/image-id"
	docker run --rm "$$(cat "$(WORKTREE)/tmp/ci/image-id")" --help

.PHONY: image-integration
image-integration: image npm-ci ## Test the exact image ID with SQL write/read and restart recovery
	@TOOLCHAIN_IMAGE=$(TOOLCHAIN_IMAGE) L03_PG_IMAGE=$(L03_PG_IMAGE) SOURCE_SHA="$$($(GIT) rev-parse HEAD)" bash tools/image-integration.sh

RECEIPT_RUN = $(DOCKER_RUN) -e GITHUB_REPOSITORY -e GITHUB_SHA -e GITHUB_WORKFLOW \
	-e GITHUB_RUN_ID -e GITHUB_RUN_ATTEMPT -e CI_NEEDS -e SOURCE_SHA="$$($(GIT) rev-parse HEAD)" \
	$(TOOLCHAIN_IMAGE) node tools/image-receipt.mjs
RECEIPT_FILES := tmp/ci/image-receipt.json tmp/ci/image-metadata.json tmp/ci/image-id tmp/ci/image-integration.json tmp/ci/admission-status.json
image-receipt: image-integration check-admission-offline ## Require source gates, admission and exact-image integration before writing a receipt
	$(RECEIPT_RUN) write $(RECEIPT_FILES)
verify-image-receipt: toolchain check-admission-offline ## Inspect the currently loaded tag and verify its exact-image receipt
	@actual_id="$$(docker image inspect $(IMAGE_TAG) --format '{{.Id}}')" && \
	  $(RECEIPT_RUN) verify tmp/ci/image-receipt.json tmp/ci/image-metadata.json "$$actual_id" tmp/ci/image-integration.json tmp/ci/admission-status.json

.PHONY: poc-bench
poc-bench: ## Sprint 20: side-by-side latency bench opendb-node vs postgres:16-alpine
	cd $(WORKTREE) && $(NPM) run poc:sentropic:bench

.PHONY: poc-bench-concurrent
poc-bench-concurrent: ## Phase B prep: multi-client concurrent INSERT+SELECT bench opendb vs PG
	cd $(WORKTREE) && $(NPM) run poc:sentropic:bench-concurrent

.PHONY: poc-musl
poc-musl: toolchain ## Build the static musl binary in a pinned Rust Alpine image
	$(DOCKER_RUN) $(MUSL_IMAGE) sh -ec \
	  'export RUSTUP_TOOLCHAIN="$$(rustup default | cut -d" " -f1)"; exec env OPENDB_SHIPPING_BUILD=1 cargo build --release --target x86_64-unknown-linux-musl -p opendb-node --locked'

.PHONY: smoke-k3s
smoke-k3s: ## Run the k3s cluster smoke (non-destructive default)
	cd $(WORKTREE) && $(NPM) run smoke:k3s

.PHONY: bench-jsonb
bench-jsonb: ## JSONB throughput bench
	cd $(WORKTREE) && $(NPM) run bench:jsonb -- --rows $${ROWS:-100}

.PHONY: bench-alter
bench-alter: ## ALTER TABLE bench
	cd $(WORKTREE) && $(NPM) run bench:alter -- --rows $${ROWS:-50}

.PHONY: bench-fk
bench-fk: ## FK insert/delete bench
	cd $(WORKTREE) && $(NPM) run bench:fk -- --rows $${ROWS:-50}

# BR11c-EX1: ODB-RAFT-11c / OQ-4 peer TLS vs plaintext measurement harness (release profile).
PEER_TLS_SOAK_SECS ?= 600
PEER_TLS_SAMPLE_COUNT ?= 200
.PHONY: measure-peer-tls
measure-peer-tls: toolchain ## Measure ODB-RAFT-11c peer TLS vs plaintext latency, handshake cost, throughput and failover (OQ-4)
	$(TOOLCHAIN_RUN) env PEER_TLS_SOAK_SECS=$(PEER_TLS_SOAK_SECS) PEER_TLS_SAMPLE_COUNT=$(PEER_TLS_SAMPLE_COUNT) \
	  $(CARGO) test -p opendb-consensus --release --locked raft::peer_tls_11c_tests::peer_tls_oq4_measurements -- --ignored --exact --nocapture

FORWARD_TLS_SAMPLE_COUNT ?= 200
.PHONY: measure-forward-tls
measure-forward-tls: toolchain ## Measure ODB-RAFT-11i TLS 1.3 forward round-trip latency and throughput (repeated, release profile, BR11i-EX3)
	$(TOOLCHAIN_RUN) env FORWARD_TLS_SAMPLE_COUNT=$(FORWARD_TLS_SAMPLE_COUNT) \
	  $(CARGO) test -p opendb-consensus --release --locked raft::peer_tls_11i_tests::peer_tls_11i_forward_measurements -- --ignored --exact --nocapture

# ----- DB workflow (local opendb-node for ad-hoc queries) -------------------

OPENDB_PGWIRE_PORT ?= 25432
OPENDB_HEALTH_PORT ?= 28080
OPENDB_DATA_DIR    ?= $(WORKTREE)/tmp/opendb-$(ENV)
OPENDB_CONTAINER   ?= sentbase-$(ENV)

# The disposable login of the local DB workflow: it exists only for the loopback
# container these targets start, never for a deployment. Both variables are
# exported, so the verifier and the client take the same bytes, and they can be
# overridden from the environment to use another credential.
OPENDB_PGWIRE_USER ?= opendb
OPENDB_PGWIRE_PASSWORD ?= local-db-password
export OPENDB_PGWIRE_USER OPENDB_PGWIRE_PASSWORD
# The verifier is staged in the worktree and mounted read-only at a fixed path.
OPENDB_VERIFIER_DIR   ?= $(WORKTREE)/tmp/opendb-verifier-$(ENV)
OPENDB_VERIFIER_PATH  := $(OPENDB_VERIFIER_DIR)/verifiers.json
OPENDB_VERIFIER_MOUNT := /etc/opendb/pgwire
OPENDB_VERIFIER_MOUNTED := $(OPENDB_VERIFIER_MOUNT)/verifiers.json
OPENDB_VERIFIER_STAGED = $(patsubst $(WORKTREE)/%,/workspace/%,$(OPENDB_VERIFIER_PATH))

# BR01-EX2: the local container loads a verifier file, so a disposable login is
# derived on private stdin before the container starts. The file is then handed
# to the image's own user in owner-readable mode, which is what the node loads.
.PHONY: db-verifier
db-verifier: image npm-ci ## DB: derive the disposable pgwire verifier file db-up mounts
	@mkdir -p "$(OPENDB_VERIFIER_DIR)"
	@rm -f "$(OPENDB_VERIFIER_PATH)"
	@printf '[{"user":"%s","password_b64":"%s"}]' "$$OPENDB_PGWIRE_USER" \
	  "$$(printf '%s' "$$OPENDB_PGWIRE_PASSWORD" | base64 -w0)" | \
	  $(DOCKER_RUN) -i -e "VERIFIER_OUT=$(OPENDB_VERIFIER_STAGED)" $(TOOLCHAIN_IMAGE) \
	  sh -ec 'exec node --import tsx tools/pgwire-verifier-cli.ts'
	@docker run --rm --user 0 -v "$(OPENDB_VERIFIER_DIR):/verifiers" --entrypoint sh \
	  "$$(cat tmp/ci/image-id)" -ec 'chown opendb:opendb /verifiers/verifiers.json && \
	    chmod 0600 /verifiers/verifiers.json && \
	    test "$$(stat -c %a:%u /verifiers/verifiers.json)" = "600:$$(id -u opendb)"'

.PHONY: db-up
db-up: image db-down db-verifier ## Spawn the pinned runtime container with explicit ownership, a verifier mount and loopback ports
	@mkdir -p "$(OPENDB_DATA_DIR)"
	@docker run --rm --user 0 -v "$(OPENDB_DATA_DIR):/var/lib/opendb" --entrypoint sh \
	  "$$(cat tmp/ci/image-id)" -ec 'chown opendb:opendb /var/lib/opendb'
	docker run -d --name "$(OPENDB_CONTAINER)" -v "$(OPENDB_DATA_DIR):/var/lib/opendb" \
	  -v "$(OPENDB_VERIFIER_DIR):$(OPENDB_VERIFIER_MOUNT):ro" \
	  -p "127.0.0.1:$(OPENDB_PGWIRE_PORT):5432" -p "127.0.0.1:$(OPENDB_HEALTH_PORT):8080" \
	  "$$(cat tmp/ci/image-id)" --node-id 1 \
	  --pgwire-verifier-file "$(OPENDB_VERIFIER_MOUNTED)"

.PHONY: db-down
db-down: ## Stop the local opendb-node started by db-up
	@set -e; found="$$(docker ps -a --filter 'name=^/$(OPENDB_CONTAINER)$$' --format '{{.Names}}')"; \
	  if [ -n "$$found" ]; then docker rm -f "$(OPENDB_CONTAINER)"; else echo 'No local DB container'; fi

.PHONY: db-reset
db-reset: db-down ## Stop opendb-node and wipe its data dir
	@rm -rf $(OPENDB_DATA_DIR)
	@echo "data dir $(OPENDB_DATA_DIR) cleared"

.PHONY: db-query
override export SQL := $(value SQL)
db-query: npm-ci ## Query the local DB through the pinned Node toolchain: SQL="SELECT * FROM t"
	@test -n "$$SQL" || { echo 'SQL is required'; exit 1; }
	$(DOCKER_RUN) --network host -e SQL -e OPENDB_PGWIRE_HOST=127.0.0.1 \
	  -e OPENDB_PGWIRE_PORT=$(OPENDB_PGWIRE_PORT) -e OPENDB_PGWIRE_USER -e OPENDB_PGWIRE_PASSWORD \
	  $(TOOLCHAIN_IMAGE) \
	  sh -ec 'exec node --import tsx tools/pgwire-exec.ts "$$SQL"'

.PHONY: db-status
db-status: ## Check whether the local opendb-node is up
	@curl -fsS http://127.0.0.1:$(OPENDB_HEALTH_PORT)/healthz && echo "" && echo "opendb-node health OK on $(OPENDB_HEALTH_PORT)" || echo "opendb-node not reachable on $(OPENDB_HEALTH_PORT)"

# ----- Audit (cross-repo grep helpers) --------------------------------------

# SENTROPIC_ROOT points at a checkout of the sentropic API repository. It has no
# default: its location is machine-specific, so set it in the environment or on
# the command line (see README.md, "Make variables"). The audit targets below
# refuse to run with a clear message when it is unset, is not a directory, or
# does not contain the files the target reads. Every use is quoted, so a value
# containing spaces stays one path.
SENTROPIC_ROOT ?=
SENTROPIC_ROOT_CHECK = test -n "$(SENTROPIC_ROOT)" || { echo 'SENTROPIC_ROOT is required: set it to a sentropic API checkout, e.g. make audit-sentropic-tables SENTROPIC_ROOT=/path/to/sentropic/api' >&2; exit 1; }; test -d "$(SENTROPIC_ROOT)" || { echo "SENTROPIC_ROOT is not a directory: $(SENTROPIC_ROOT)" >&2; exit 1; }
SENTROPIC_ROOT_CHECK_SCHEMA = test -f "$(SENTROPIC_ROOT)/src/db/schema.ts" || { echo "SENTROPIC_ROOT does not contain src/db/schema.ts: $(SENTROPIC_ROOT)" >&2; exit 1; }
SENTROPIC_ROOT_CHECK_DRIZZLE = test -d "$(SENTROPIC_ROOT)/drizzle" || { echo "SENTROPIC_ROOT does not contain a drizzle/ directory: $(SENTROPIC_ROOT)" >&2; exit 1; }; ls "$(SENTROPIC_ROOT)/drizzle"/*.sql >/dev/null 2>&1 || { echo "SENTROPIC_ROOT drizzle/ contains no .sql file: $(SENTROPIC_ROOT)" >&2; exit 1; }
SENTROPIC_ROOT_CHECK_SRC = test -d "$(SENTROPIC_ROOT)/src" || { echo "SENTROPIC_ROOT does not contain a src/ directory: $(SENTROPIC_ROOT)" >&2; exit 1; }; test -n "$$(find "$(SENTROPIC_ROOT)/src" -name '*.ts' -print 2>/dev/null | head -n 1)" || { echo "SENTROPIC_ROOT src/ contains no .ts file: $(SENTROPIC_ROOT)" >&2; exit 1; }

.PHONY: audit-sentropic-tables
audit-sentropic-tables: ## Count Drizzle pgTable() declarations in sentropic
	@$(SENTROPIC_ROOT_CHECK)
	@$(SENTROPIC_ROOT_CHECK_SCHEMA)
	@grep -cE "pgTable\(" "$(SENTROPIC_ROOT)/src/db/schema.ts"

.PHONY: audit-sentropic-types
audit-sentropic-types: ## Histogram of column types declared in sentropic migrations
	@$(SENTROPIC_ROOT_CHECK)
	@$(SENTROPIC_ROOT_CHECK_DRIZZLE)
	@grep -ohE '\b(text|timestamp|jsonb|boolean|integer|bigint|uuid|varchar|numeric|serial|date|interval|bytea)\b' "$(SENTROPIC_ROOT)/drizzle"/*.sql | sort | uniq -c | sort -rn

.PHONY: audit-sentropic-verbs
audit-sentropic-verbs: ## Drizzle verb usage histogram in sentropic src/
	@$(SENTROPIC_ROOT_CHECK)
	@$(SENTROPIC_ROOT_CHECK_SRC)
	@printf "%-20s %5d\n" ".select(" "$$(grep -rE '\.select\(' "$(SENTROPIC_ROOT)/src" --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".update(" "$$(grep -rE '\.update\(' "$(SENTROPIC_ROOT)/src" --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".delete(" "$$(grep -rE '\.delete\(' "$(SENTROPIC_ROOT)/src" --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".insert(" "$$(grep -rE '\.insert\(' "$(SENTROPIC_ROOT)/src" --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".where(and(" "$$(grep -rE '\.where\(and\(' "$(SENTROPIC_ROOT)/src" --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".where(or(" "$$(grep -rE '\.where\(or\(' "$(SENTROPIC_ROOT)/src" --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".where(eq(" "$$(grep -rE '\.where\(eq\(' "$(SENTROPIC_ROOT)/src" --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".returning(" "$$(grep -rE '\.returning\(' "$(SENTROPIC_ROOT)/src" --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" "db.transaction(" "$$(grep -rE 'db\.transaction\(' "$(SENTROPIC_ROOT)/src" --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" "groupBy/agg" "$$(grep -rE '\.groupBy\(|\.having\(|count\(|sum\(|max\(|min\(|avg\(' "$(SENTROPIC_ROOT)/src" --include='*.ts' 2>/dev/null | wc -l)"

.PHONY: audit-sentropic-grep
override export PATTERN := $(value PATTERN)
audit-sentropic-grep: ## Generic grep over sentropic src: PATTERN="..."
	@$(SENTROPIC_ROOT_CHECK)
	@$(SENTROPIC_ROOT_CHECK_SRC)
	@test -n "$$PATTERN" || { echo 'PATTERN is required'; exit 1; }
	@grep -rE --include='*.ts' -- "$$PATTERN" "$(SENTROPIC_ROOT)/src" | head -50

.PHONY: cloc
cloc: ## Count lines of code in the opendb workspace
	@cd $(WORKTREE) && cloc --vcs=git crates tools tests docs 2>/dev/null || echo "cloc not installed"
