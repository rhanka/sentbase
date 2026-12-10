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

# Resolved with docker buildx imagetools inspect; rust:bookworm tracks the
# stable channel in rust-toolchain.toml. Both official images use Bookworm.
RUST_IMAGE := $(shell awk '/^FROM .* AS rust$$/ { print $$2 }' tools/Dockerfile.pins)
NODE_IMAGE := $(shell awk '/^FROM .* AS node$$/ { print $$2 }' tools/Dockerfile.pins)
MUSL_IMAGE := $(shell awk '/^FROM .* AS musl$$/ { print $$2 }' tools/Dockerfile.pins)
ACTIONLINT_IMAGE := $(shell awk '/^FROM .* AS actionlint$$/ { print $$2 }' tools/Dockerfile.pins)
export BUILDX_CONFIG := $(WORKTREE)/tmp/toolchain/buildx
TOOLCHAIN_IMAGE := sentbase-toolchain:v1-$(shell printf '%s' '$(RUST_IMAGE) $(NODE_IMAGE)' | sha256sum | cut -c1-16)
DOCKER_RUN = docker run --rm --init --user "$$(id -u):$$(id -g)" \
	-v "$(WORKTREE):/workspace" -w /workspace -e HOME=/tmp \
	-e CARGO_HOME=/workspace/tmp/toolchain/target/cargo \
	-e npm_config_cache=/workspace/tmp/toolchain/npm
TOOLCHAIN_RUN = $(DOCKER_RUN) $(TOOLCHAIN_IMAGE) \
	sh -ec 'export RUSTUP_TOOLCHAIN="$$(rustup default | cut -d" " -f1)"; exec "$$@"' --
# The admission status records the commit it was computed for; the image receipt compares it to GITHUB_SHA.
ADMISSION_RUN = $(DOCKER_RUN) -e GITHUB_SHA $(TOOLCHAIN_IMAGE) \
	sh -ec 'export RUSTUP_TOOLCHAIN="$$(rustup default | cut -d" " -f1)"; exec "$$@"' --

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

.PHONY: toolchain npm-ci
toolchain: ## Build the pinned Rust + Node toolchain (Docker is the only host toolchain)
	@mkdir -p "$(WORKTREE)/tmp/toolchain/target/cargo" "$(WORKTREE)/tmp/toolchain/npm"
	@docker image inspect $(TOOLCHAIN_IMAGE) >/dev/null 2>&1 || \
	printf '%s\n' 'FROM $(NODE_IMAGE) AS node' 'FROM $(RUST_IMAGE)' \
	  'RUN rustup component add clippy rustfmt' \
	  'COPY --from=node /usr/local/bin/node /usr/local/bin/node' \
	  'COPY --from=node /usr/local/lib/node_modules /usr/local/lib/node_modules' \
	  'RUN ln -s ../lib/node_modules/npm/bin/npm-cli.js /usr/local/bin/npm && ln -s ../lib/node_modules/npm/bin/npx-cli.js /usr/local/bin/npx' \
	  | docker build -t $(TOOLCHAIN_IMAGE) -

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
	  sh -ec 'export RUSTUP_TOOLCHAIN="$$(rustup default | cut -d" " -f1)"; \
	    cargo install --quiet --locked --root /tmp/audit cargo-audit --version $(CARGO_AUDIT_VERSION); \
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
	$(TOOLCHAIN_RUN) $(CARGO) build --workspace --release --locked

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

# ----- Recovery runner image (BR19-EX1/EX2) --------------------------------
# The image carries the recovery CLI, s5cmd and kubectl. Everything the build verifies comes from
# tools/admission/binaries.json, copied into the build context as the validated register, together with
# the manifest derived from it: no digest reaches the build as a free argument, and runner-image-inputs
# refuses a Dockerfile whose ADD lines no longer name the release URLs the register pins. The image and
# the register therefore cannot drift apart silently (cross review round 1, P0).

RUNNER_IMAGE_TAG ?= sentbase-recovery-runner:$(ENV)
RUNNER_IMAGE_DIST := packages/sentbase-recovery/dist
# The build context: a directory, so the register and the manifest are context files the Dockerfile COPYs.
RUNNER_IMAGE_CONTEXT := tmp/ci/runner-image-context
# The manifest the image bakes beside its binaries, as the register records each executable digest.
RUNNER_IMAGE_DIGESTS := tmp/ci/runner-image-digests.json

# The validated register and the manifest derived from it, written into the build context, and the CLI
# copied beside them: the context is a directory because the Dockerfile reads three of its files.
define runner_image_context
	@mkdir -p "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)"
	@cp tools/admission/binaries.json "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)/binaries.verified.json"
	@$(DOCKER_RUN) $(TOOLCHAIN_IMAGE) node_modules/.bin/tsx tools/admission/runner-image-inputs.ts --manifest \
	  > "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)/runner-image-manifest.json"
	@rm -rf "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)/$(RUNNER_IMAGE_DIST)" \
	  "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)/packages/sentbase-recovery/bin" \
	  "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)/packages/sentbase-recovery/package.json"
	@mkdir -p "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)/packages/sentbase-recovery"
	@cp -R "$(WORKTREE)/$(RUNNER_IMAGE_DIST)" "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)/$(RUNNER_IMAGE_DIST)"
	@cp -R "$(WORKTREE)/packages/sentbase-recovery/bin" "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)/packages/sentbase-recovery/bin"
	@cp "$(WORKTREE)/packages/sentbase-recovery/package.json" "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)/packages/sentbase-recovery/package.json"
endef

.PHONY: runner-image-inputs
runner-image-inputs: npm-ci ## Check the runner image build inputs against the binary register
	$(TOOLCHAIN_RUN) node_modules/.bin/tsx tools/admission/runner-image-inputs.ts --build-args

.PHONY: runner-image
runner-image: npm-ci runner-image-inputs ## Build the digest-pinned recovery runner image (offline test: runner-image-test)
	$(TOOLCHAIN_RUN) $(NPM) run build --prefix packages/sentbase-recovery
	@mkdir -p "$(WORKTREE)/tmp/ci"
	$(runner_image_context)
	@mapfile -t args < <($(DOCKER_RUN) $(TOOLCHAIN_IMAGE) node_modules/.bin/tsx tools/admission/runner-image-inputs.ts --build-arg); \
	  set -o pipefail; cp "$(WORKTREE)/Dockerfile.recovery-runner" "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)/Dockerfile" && \
	  tar -C "$(WORKTREE)/$(RUNNER_IMAGE_CONTEXT)" --sort=name --owner=0 --group=0 --numeric-owner \
	  --mtime='UTC 1970-01-01' -cf - Dockerfile binaries.verified.json runner-image-manifest.json \
	  $(RUNNER_IMAGE_DIST) packages/sentbase-recovery/bin packages/sentbase-recovery/package.json | \
	  docker build --platform linux/amd64 --provenance=false -t $(RUNNER_IMAGE_TAG) $${args[@]} \
	  --metadata-file "$(WORKTREE)/tmp/ci/runner-image-metadata.json" -f Dockerfile -
	@docker image inspect $(RUNNER_IMAGE_TAG) --format '{{.Id}}' > "$(WORKTREE)/tmp/ci/runner-image-id"
	@$(DOCKER_RUN) $(TOOLCHAIN_IMAGE) node_modules/.bin/tsx tools/admission/runner-image-inputs.ts --manifest > "$(WORKTREE)/$(RUNNER_IMAGE_DIGESTS)"

# The network mode the image test may use for its HTTPS step. This host resolves no network from inside a
# build, so the default keeps the run offline and the test proves the CA bundle instead; a host with egress
# passes RUNNER_IMAGE_TEST_NETWORK=bridge and the test reaches an HTTPS host from inside the image.
RUNNER_IMAGE_TEST_NETWORK ?= none

.PHONY: runner-image-test
runner-image-test: runner-image ## Run the built image: doctor binds s5cmd and kubectl, a tampered binary is refused
	@bash tools/recovery-image-test.sh "$$(cat $(WORKTREE)/tmp/ci/runner-image-id)" "$(WORKTREE)/$(RUNNER_IMAGE_DIGESTS)" "$(RUNNER_IMAGE_TEST_NETWORK)"

.PHONY: check
check: lint test check-ts check-no-python check-manifests vitest test-recovery test-image-receipt test-attribution test-workflow check-license check-image-inputs check-admission check-ci scope-check ## Full check pipeline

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

# Preserve command-line dollars as data, including Make function syntax.
override export MSG := $(value MSG)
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
.PHONY: check-image-inputs
check-image-inputs: toolchain ## Check runtime and toolchain image pins without live package resolution
	$(TOOLCHAIN_RUN) node tools/check-image-inputs.mjs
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
	@TOOLCHAIN_IMAGE=$(TOOLCHAIN_IMAGE) SOURCE_SHA="$$($(GIT) rev-parse HEAD)" bash tools/image-integration.sh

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
	  'export RUSTUP_TOOLCHAIN="$$(rustup default | cut -d" " -f1)"; exec cargo build --release --target x86_64-unknown-linux-musl -p opendb-node --locked'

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

# ----- DB workflow (local opendb-node for ad-hoc queries) -------------------

OPENDB_PGWIRE_PORT ?= 25432
OPENDB_HEALTH_PORT ?= 28080
OPENDB_DATA_DIR    ?= $(WORKTREE)/tmp/opendb-$(ENV)
OPENDB_CONTAINER   ?= sentbase-$(ENV)

.PHONY: db-up
db-up: image db-down ## Spawn the pinned runtime container with explicit ownership and loopback ports
	@mkdir -p "$(OPENDB_DATA_DIR)"
	@docker run --rm --user 0 -v "$(OPENDB_DATA_DIR):/var/lib/opendb" --entrypoint sh \
	  "$$(cat tmp/ci/image-id)" -ec 'chown opendb:opendb /var/lib/opendb'
	docker run -d --name "$(OPENDB_CONTAINER)" -v "$(OPENDB_DATA_DIR):/var/lib/opendb" \
	  -p "127.0.0.1:$(OPENDB_PGWIRE_PORT):5432" -p "127.0.0.1:$(OPENDB_HEALTH_PORT):8080" \
	  "$$(cat tmp/ci/image-id)" --node-id 1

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
	  -e OPENDB_PGWIRE_PORT=$(OPENDB_PGWIRE_PORT) $(TOOLCHAIN_IMAGE) \
	  sh -ec 'exec node --import tsx tools/pgwire-exec.ts "$$SQL"'

.PHONY: db-status
db-status: ## Check whether the local opendb-node is up
	@curl -fsS http://127.0.0.1:$(OPENDB_HEALTH_PORT)/healthz && echo "" && echo "opendb-node health OK on $(OPENDB_HEALTH_PORT)" || echo "opendb-node not reachable on $(OPENDB_HEALTH_PORT)"

# ----- Audit (cross-repo grep helpers) --------------------------------------

SENTROPIC_ROOT ?= /home/antoinefa/src/sentropic/api

.PHONY: audit-sentropic-tables
audit-sentropic-tables: ## Count Drizzle pgTable() declarations in sentropic
	@grep -cE "pgTable\(" $(SENTROPIC_ROOT)/src/db/schema.ts

.PHONY: audit-sentropic-types
audit-sentropic-types: ## Histogram of column types declared in sentropic migrations
	@grep -ohE '\b(text|timestamp|jsonb|boolean|integer|bigint|uuid|varchar|numeric|serial|date|interval|bytea)\b' $(SENTROPIC_ROOT)/drizzle/*.sql | sort | uniq -c | sort -rn

.PHONY: audit-sentropic-verbs
audit-sentropic-verbs: ## Drizzle verb usage histogram in sentropic src/
	@printf "%-20s %5d\n" ".select(" "$$(grep -rE '\.select\(' $(SENTROPIC_ROOT)/src --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".update(" "$$(grep -rE '\.update\(' $(SENTROPIC_ROOT)/src --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".delete(" "$$(grep -rE '\.delete\(' $(SENTROPIC_ROOT)/src --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".insert(" "$$(grep -rE '\.insert\(' $(SENTROPIC_ROOT)/src --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".where(and(" "$$(grep -rE '\.where\(and\(' $(SENTROPIC_ROOT)/src --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".where(or(" "$$(grep -rE '\.where\(or\(' $(SENTROPIC_ROOT)/src --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".where(eq(" "$$(grep -rE '\.where\(eq\(' $(SENTROPIC_ROOT)/src --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" ".returning(" "$$(grep -rE '\.returning\(' $(SENTROPIC_ROOT)/src --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" "db.transaction(" "$$(grep -rE 'db\.transaction\(' $(SENTROPIC_ROOT)/src --include='*.ts' 2>/dev/null | wc -l)"
	@printf "%-20s %5d\n" "groupBy/agg" "$$(grep -rE '\.groupBy\(|\.having\(|count\(|sum\(|max\(|min\(|avg\(' $(SENTROPIC_ROOT)/src --include='*.ts' 2>/dev/null | wc -l)"

.PHONY: audit-sentropic-grep
override export PATTERN := $(value PATTERN)
audit-sentropic-grep: ## Generic grep over sentropic src: PATTERN="..."
	@test -n "$$PATTERN" || { echo 'PATTERN is required'; exit 1; }
	@grep -rE --include='*.ts' -- "$$PATTERN" "$(SENTROPIC_ROOT)/src" | head -50

.PHONY: cloc
cloc: ## Count lines of code in the opendb workspace
	@cd $(WORKTREE) && cloc --vcs=git crates tools tests docs 2>/dev/null || echo "cloc not installed"
