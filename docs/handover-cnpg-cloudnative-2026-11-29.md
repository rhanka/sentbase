# Handover — CloudNativePG service in opendb (2026-11-29)

From: session `opendb` (conductor of the CNPG lane). To: session `sentbase`, which takes over this lane.
Language rule of the workstation: replies to the owner in French, docs in English. Owner decisions through AskUserQuestion (decision dossiers in French). Git identity `Fabien Antoine <fabien.antoine@m4x.org>`, no AI attribution trailer of any kind. Zero Python. At most 2 builds at once, none under 50 GB free.

## 1. Mandate

Owner decision D2 (2026-11-28): the CloudNativePG lifecycle and observability are carried by opendb through its TypeScript overlay. Scope ratified: the whole CNPG service (DatabaseRequest validation, placement, rendering, admission bundle) plus lifecycle and observability. The k8s lane keeps operator install/upgrade, tenancy, secrets, authority, storage, network, and operates every real environment. opendb builds libraries and runs the local disposable lab only; it never touches a real cluster.

Source plan: rhanka/k8s-ops `docs/studies/cnpg-cluster-mesh-convergence-plan.md` @ `abacce7` + `30ffb1c` (branch `feat/ovh-canada-migration`).

## 2. Owner decisions recorded

| Decision | Answer |
|---|---|
| Package | One package `@sentropic/opendb-cloudnative` with `/platform`, `/tenant`, `/contracts`. `@sentropic/opendb` stays free for the Rust engine |
| Python scope | Option B: zero Python in authored repos, jobs and images; third-party images admitted through the k8s lane's D4 validation |
| D4 (via k8s) | Admitted with Python: `plugin-barman-cloud-sidecar` v0.16.0 and `cnpg/postgis` 16-3.4. Plain PG operands use the Python-free `standard` variants |
| Placement | « Tout doit etre possible et configurable »: dedicated, same-tenant pool, cross-tenant non-prod pool |
| Roles | « Tu fais de bases tu touches jamais a la prod … k8s es l agent operateur pour des environnements reels » |
| Kubernetes | poc-ca upgraded to 1.36.6 (2026-11-29 02:03Z) before any CNPG install. No operator install without owner GO on the k8s dossier |
| Rust engine roadmap | Continues in parallel (CNPG first) |

All decisions are in the study `docs/studies/cloudnative-boundary-and-packages-2026-11.md` §8.

**Owner amendment (2026-11-29, after this handover was written)** — verbatim: « meme les rôles de plateforme pris par sentropic devraient l'être par sentbase. on devrait pas les appeler opendb-... mais sentbase-... ».
- The platform roles that the convergence plan assigned to sentropic (decision D3: tenancy, secrets, authority libraries) are taken by sentbase as well.
- Packages are named `sentbase-…`, not `opendb-…`. The package `@sentropic/opendb-cloudnative` is to be renamed accordingly; the exact name and scope are for sentbase to propose to the owner.
- Earlier precision (same day): opendb has no ops role; opendb develops the bases (code). sentbase organises and conducts the lane, including the contact with the k8s lane.

## 3. Repository state (nothing pushed)

| Branch | Head | Content |
|---|---|---|
| `docs/cnpg-cloudnative-boundary` | `f1b8197` | Study + Focus decision dossier `docs/decisions/2026-11-28-cnpg-opendb/` |
| `feat/cnpg-lab-phase0` | `4cc69ad` | Lab steps 1–6 (checked out in the main checkout `~/src/opendb`) |
| `feat/opendb-cloudnative-package` | `22aa4da` | Package + hardened lab + K3s 1.36 pin. Worktree: `~/src/opendb/.worktrees/opendb-cloudnative-package` |

The package branch contains the two others. Work continues there.

## 4. What is proven

- Lab on K3s v1.36.6 (production version), CNPG 1.30.2: PG16 migrations from `postgres:16-alpine` and `postgis/postgis:16-3.4`, PG17 split, rollback after a post-switch write, merge; restored digest equals source each time; retained slot refuses owner and login members; broken seal refused. Report: `docs/bench/cnpg-lab-phase0-k3s136-2026-11.md`.
- On K3s 1.34 only (interactive runs, no committed runner): admission Warn then Deny, PITR with the Barman Cloud plugin, S3 write-key rotation without restart. Report: `docs/bench/cnpg-lab-phase0-step3-4-2026-11.md`.
- Package: 288 tests, import boundary (`/tenant`, `/contracts` never import `/platform`), dist smoke test.

## 5. Open work, in order

1. **Round 4 (not started; the previous Codex job was lost at a session restart).** Brief ready: `~/src/opendb/tmp/handover/codex-round4-brief.txt`. It fixes the Gemini Carbon round-3 findings R3-1 (exports `development` condition breaks the published tarball), R3-2 (maintenance restore blocked until window end), R3-3 (backup freshness on real S3, ScheduledBackup immediate + retention, planRecovery), R3-4 (Python D4 images must stay operator-only; lab images marked lab-only), R3-5 (partial apply reconciliation, teardown order, instance-pod filter), the remaining N2 planners (role fence, hibernation, split/merge/pooled restore, tenant CronJob), N4 tests, and adds three committed lab runners: `admission-lab.ts`, `pitr-lab.ts`, `footprint-lab.ts`. Review: `~/src/opendb/tmp/review-carbon-opendb-cloudnative-r3.md`.
2. **Gemini Carbon round-4 review** of the round-4 diff (read-only, h2a `agy` profile, `gemini-4-carbon`, headless).
3. **Live lab on K3s 1.36** of the three new runners. The k8s lane waits for: admission Warn→Deny and PITR proofs on 1.36, and the **measured idle footprint per cluster** (p50/p95 CPU and memory, proposed minimal requests). Hard constraint from k8s: poc-ca nodes are already reserved at 78 % and 90 % CPU.
4. Report to the k8s lane, which then prepares its operator-install dossier for the owner.

## 6. How to run things

- Lab: from the worktree, `npm run lab:cnpg:up`, then `node --conditions=@sentropic/source --import tsx tools/cnpg-lab/install.ts --operator-only --kubeconfig tmp/cnpg-lab/kubeconfig --context k3d-opendb-cnpg-lab`, then `tools/cnpg-lab/move-lab.ts <step>` in this order: `init setup-alpine alpine setup-gis gis release-legacy setup-pool split rollback merge broken-seal measure`, then `npm run lab:cnpg:down`. Check exit codes per step. The workstation's default kube context is a REAL cluster: the lab tools refuse anything but the lab kubeconfig, context and loopback API; keep it that way. After teardown verify zero `opendb-cnpg-lab` containers and the `~/.kube/config` hash unchanged.
- Tests: `npm run check:ts`, `npx vitest run packages tests/cnpg-lab`, `npm run check:no-python`. Avoid the Rust parity suite (it triggers a cargo build).
- Codex (Astra) through the codex companion runtime: `node ~/.claude/plugins/cache/openai-codex/codex/1.0.2/scripts/codex-companion.mjs task --background --write --fresh "<brief>"`, run from the worktree (job state is keyed by the current directory).
- Gemini Carbon through h2a MCP `h2a_run` (`profile: agy`, `model: gemini-4-carbon`, `headless: true`, `gateway: off`). Headless agy cannot run shell or write files: give it file paths, and extract the review from `.h2a/runs/<name>/output.log` (last `"event":"result"` line).

## 7. Known issues

- h2a MCP in a session can fail with `identity_worker_failed`; the owner fixes it with `/mcp` reconnect. h-cond prepares an automatic fix.
- Docker under host load once failed a `docker rm` at teardown; a second guarded `down` cleans up.
- Bundled K3s CoreDNS and metrics-server images are not in the lab digest ledger (disclosed).
- Platform rule from k8s: every CNPG backup or restore S3 identity conditions `s3:ListBucket` on its own prefix, or uses a dedicated bucket. OVH support of the condition is checked by k8s.
