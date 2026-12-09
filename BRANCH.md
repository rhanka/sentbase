# feat: Lot 0.2 stage B step 6b — owner exceptions, operand re-pin, admission gate

## Objective
Close lot 0.2 stage B: record the three owner decisions as dated `EX-*.json` exceptions, re-pin the tenant
operands to PostgreSQL 18/19 `standard-trixie`, fix the first-party licence and the stale npm SBOM, resolve
rule RS, and wire the admission gate into `make check` and CI so the register is green through decisions.

## Scope / Guardrails
- Scope limited to the admission register, the tenant operand pins and the gate wiring.
- Make-only workflow; branch work in worktree `tmp/l02b6`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- No lab start (the conductor runs the CNPG lab later); no real kube context, no `.env`, no bucket.

## Owner decisions of 2026-12-08 (recorded in Track, verbatim answers)
- **Q1 — "A : exceptions 90 j (Recommandé)".** D-A licence rule unchanged; four `EX-*.json` files of 90
  days (J = 2026-12-08, expiry 2027-03-08, alert J+76 = 2027-02-22), each subject listed by full digest and
  exact `reasonsSha256`, `decidedBy: owner`. Track decision `01M9AP01X22R0Y2V6TH9Z9939S`.
- **Q2 — "A : chiffré côté client (Recommandé)".** Client-side encryption with the tenant key, single
  `sbenc1` container (already implemented in lot 1.0); `SBA1` withdrawn. Recorded, no code change expected.
  Track decision `01M9AP05M3FRDC536XETQNNM1X`.
- **Q3 — "A : 18 et 19, Debian 13 (Recommandé)".** Superseded on 2026-12-08 by the owner answer
  "18 maintenant, 1.31 dès stable (Recommandé)": the tenant operands are
  `ghcr.io/cloudnative-pg/postgresql:18-standard-trixie` alone with operator CNPG 1.30.2 (supported 15–18).
  PostgreSQL 19 `standard-trixie` is withdrawn from the admitted release set until CNPG 1.31.0 is released
  stable, then the operator is bumped, scanned, lab-proven and 19 is added back. Track decision
  `01M9AP05RXGXGT8GJS9D43Q1VZ` for Q3; the 2026-12-08 answer narrows it and is recorded verbatim below.
- **Q4 — "18 maintenant, 1.31 dès stable (Recommandé)" (2026-12-08).** PostgreSQL 18 only. `19-standard-trixie`
  is removed from the admitted operands, its tag pattern, the catalog/render defaults, the request rule,
  the tests/fixtures, its evidence file and its line in `EX-20261208-01`. Follow-up:
  **CNPG 1.31.0 stable: bump operator, rescan, CNPG lab, re-admit 19-standard-trixie.**

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `.track/**` — owner decisions recorded through the `track` CLI (append-only, single writer)
  - `admission/**`
  - `tools/admission/**`
  - `tests/admission/**`
  - `tools/cnpg-lab/versions.json`
  - `tools/cnpg-lab/render.ts`
  - `tools/cnpg-lab/admission.ts`
  - `tools/cnpg-lab/admission-lab.ts`
  - `tools/cnpg-lab/footprint-lab.ts`
  - `tools/cnpg-lab/move-fixtures.ts`
  - `tools/cnpg-lab/move-lab.ts`
  - `tools/cnpg-lab/pitr-lab.ts`
  - `tests/cnpg-lab/**`
  - `packages/sentbase-cloudnative/src/**`
  - `packages/sentbase-cloudnative/test/**`
  - `packages/sentbase-cloudnative/package.json`
  - `packages/sentbase-recovery/src/**`
  - `packages/sentbase-recovery/test/**`
  - `tools/image-receipt.mjs`
  - `tools/image-receipt.test.mjs`
  - `harness.profile.json`
  - `docs/security/ARCHIVE-PROTECTION.md`
  - `BRANCH.md`
- **Forbidden Paths (must not change in this branch)**:
  - every Dockerfile
  - `package-lock.json`
  - `Cargo.toml`
  - `Cargo.lock`
  - `.githooks/**`
  - `LICENSE`
  - any `.env`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `Makefile` — gate wiring (`make check`), see `BR02-EX1`
  - `.github/workflows/ci.yml` — gate wiring, see `BR02-EX2`
  - `admission/policy.json`, `admission/policy-source.json`, `admission/decisions/**` — see `BR02-EX3`
    (declared now; used only when a policy or decision file changes)

## Feedback Loop
- conductor/owner: `acknowledge` — three decisions answered 2026-12-08 and recorded in Track.
- subagent/agent: none.

## Exceptions
- **BR02-EX1 — `Makefile`.** Reason: §11 step 6b and §5.4 require `check-admission` in `make check`, the
  admission prerequisite on `image-receipt`/`verify-image-receipt`, and new targets §5 names. Impact: the
  global check pipeline gains one register gate; `image-receipt` refuses when the register does not pass.
  Rollback: revert the target and recipe hunks, one commit.
- **BR02-EX2 — `.github/workflows/ci.yml`.** Reason: §6 puts `check-admission-offline` in job `lint` and
  `check-admission` in job `test`. Impact: a PR that moves a pin fails until new evidence is committed.
  Rollback: revert the two `make` lines.
- **BR02-EX3 — `admission/policy.json`, `admission/policy-source.json`, `admission/decisions/**`.** Reason:
  Q1 writes four decision files; Q3 narrows `admittedTagPatterns` to the 18/19 `standard-trixie` operands.
  Impact: the register policy and its decisions change together, diff-reviewed. Rollback: revert the policy
  and decision hunks; verdicts and `REPORT.md` are regenerated.

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline & constraints**
  - [x] Confirm worktree `tmp/l02b6` and branch `feat/lot-0.2b-step6b`; disk free ≥ 50 GB.
  - [x] Declare `BR02-EX1`/`EX2`/`EX3`; record the three owner decisions in Track.
- [x] **Lot 1 — First-party licence and stale npm SBOM**
  - [x] `"license": "MIT"` in `packages/sentbase-cloudnative/package.json`.
  - [x] Regenerate `admission/sbom/npm.cdx.json` with `make sbom`.
- [x] **Lot 2 — Re-pin the tenant operands to 18/19 `standard-trixie`**
  - [x] Ledger, policy patterns, catalog/render defaults, contracts, tests and fixtures; default major 18.
  - [x] Report CNPG 1.30.2 PostgreSQL 19 support (verified/unverified) and PostGIS 18 availability.
- [x] **Lot 3 — Rescan and recompute**
  - [x] `make admission-scan` for the two new digests; `make admission-verdicts`.
- [x] **Lot 4 — Owner exceptions**
  - [x] Four `EX-*.json` per dossier §4 with the new digests; recompute verdicts.
- [x] **Lot 5 — Gate wiring and receipt**
  - [x] `check-admission`/`check-admission-offline` in `make check` and CI; receipt field; tests; rule RS.
- [x] **Lot 7 — Withdraw PostgreSQL 19 `standard-trixie`**
  - [x] `19-standard-trixie` removed from `tools/cnpg-lab/versions.json`, the policy tag pattern (`18` only),
    the catalog/render/request defaults, the footprint and move lab fixtures and their tests, its evidence
    file and its line in `EX-20261208-01` (with the decision verbatim in that file's `notes`).
  - [x] Verdicts and `REPORT.md` recomputed; follow-up line added above (CNPG 1.31.0 stable).
- [x] **Lot 8 — Clear rule RS**
  - [x] `s5cmd` v2.3.0 (MIT) and `kubectl` v1.37.3 (Apache-2.0) pinned by release URL and SHA-256 in
    `tools/admission/binaries.json`, scanned as `release` artifacts into `admission/evidence/artifacts/`;
    removed from `admission/components.json`. Both come out `conforming`, so `EX-20261208-02` is unchanged:
    the Go-without-SBOM exception the owner approved on 2026-12-08 ("A : exceptions 90 j", same expiry) was
    not needed for them. No exception added.
- [x] **Lot 9 — Cross review fixes**
  - [x] **P0.1 — rule RS and the binary registry fail closed.** `tools/admission/pins.ts` reads
    `tools/admission/binaries.json` strictly (`readBinaryRegistry`): a missing file, malformed JSON,
    a non-object document, a missing or empty `binaries` array, a duplicate id, or an entry without
    id/kind/scope/version/url/licence/checksumSource/sha256/referencePatterns is a problem, and
    `check.ts` turns every problem into register drift (exit 2). RS keeps its pre-existing strictness
    for anything not admitted and adds `referenced-unpinned:<id>`: a required binary (s5cmd, kubectl)
    the registry does not pin, but the release surface names, is a policy failure. Negative tests for
    each case in `tests/admission/binaries.test.ts`.
  - [x] **P0.2 + P0.3 — receipt expiry fails closed, and covers every relied-on exception.**
    `tools/image-receipt.mjs` resolves the verification day (injectable; default: current UTC day)
    in **both** creation and verification, refuses a malformed day instead of coercing it, and
    refuses on or after the expiry (`2027-03-08` exactly is refused; `2027-03-07` passes). An
    `exception-received` verdict with a null, missing or malformed expiry is refused. The status now
    carries `exceptions[]` (every decision covering an admitted gated row, with the subjects it
    keeps admissible) and a top-level `earliestExpiry` = the earliest across all of them, so the
    receipt is bound to a shipped dependency's lapse, not only to our own image. A status whose
    `earliestExpiry` is later than its own exception list is refused. A manual CLI round-trip showed
    the status writer emitting bare hex where the receipt requires `sha256:<hex>`: the writer now
    writes the prefixed form, and a receipt test pins that requirement.
  - [x] **P0.4 — the PostGIS operand is operator-only on the tenant path.** `contracts/request.ts`
    no longer advertises the `postgis` flavor or its major: the schema enum is `[18]` and enum
    `flavor` is `["standard"]`, and the validator states the operator-only reason (EX-20261208-03).
    `platform/catalog.ts` `renderCatalog` takes an actor and refuses a `postgis` catalog for a
    tenant; `renderAdmission` and the CNPG lab helper render as `operator`, the only path that
    builds it. `plan()` therefore cannot render a tenant PostGIS cluster. Tests: tenant request at
    majors 16/18/19 refused, `renderCatalog(postgis)` refused, operator render still pinned.
  - [x] **P1.1 — exactly `18-standard-trixie`.** `standardFamily()` and the policy tag pattern admit
    only the pinned `ghcr.io/cloudnative-pg/postgresql:18-standard-trixie`: no `19-standard-*`, no
    other `18-*` tag of that repository.
  - [x] **P1.2 — the pin's provenance and reference patterns are consumed.** `referencePatterns` feeds
    rule RS through `rsReferencePatterns` (P0.1: `referenced-unpinned`). `checksumSource` is now
    resolved: `tools/admission/binary-pins.ts` (`make check-binary-pins`, network allowed for this pin
    step only, deliberately outside `make check`) refuses a pin its publisher does not list.
    Run on 2026-12-08: `2/2 pins confirmed` (s5cmd v2.3.0 via `s5cmd_checksums.txt`, kubectl v1.37.3
    via `kubectl.sha256`).
    **Execution binding — unverified.** `packages/sentbase-recovery` only checks that `s5cmd` and
    `kubectl` are on `PATH` (`binaryOnPath` in `commands.ts`); it has no download-and-verify path, so
    nothing establishes that the runner executes the pinned bytes. Follow-up (not this branch): install
    the two binaries from `tools/admission/binaries.json` (url + sha256) in the recovery runner and
    verify before exec, then the pin would bind execution.
  - [x] **P1.6 — the footprint lab requests major 18.** `tools/cnpg-lab/footprint-lab.ts`
    `pg17Cluster` asked major 16 from the standard catalog, which now carries 18 alone; both
    footprint clusters request 18. `tests/cnpg-lab/runners.test.ts` no longer normalizes the
    inconsistency: it asserts 18 for both.
  - [x] **P1.7 — the superseding owner answer is recorded.** `admission/decisions/EX-20261208-01.json`
    `notes.superseded` records, dated 2026-12-08 and `decidedBy: owner`, the verbatim answer
    "18 maintenant, 1.31 dès stable (Recommandé)" (Q4), its effect on Q3 and the follow-up line. The
    Track decision for Q4 is written by the conductor through the `track` CLI: `01M9B9YX44SPVZ4MGH3TGC2RWD`
    (option A, outcome go, numbered). The exception note keeps `pending — written by the conductor` so the
    exception file hashes do not move.
- [ ] **Lot 6 — Final validation** (open until the owner sign-off below)
  - [x] `make lint`, `make test`, `make vitest MAXWORKERS=2`, `make check-ts`, `make check-no-python`,
        `make scope-check`, `make check-attribution ATTRIBUTION_RANGE=origin/main..HEAD`,
        `make check-admission-offline`, `make check-admission`, `make test-admission`.
  - [x] PR body = this `BRANCH.md`; CI green on the PR (all 8 jobs, run on the round-5 fixes).
  - [x] Cross review, GPT-6.2 Extra High, six rounds: r1 CHANGES (4 P0, 7 P1), r2 CHANGES (2 P0, 4 P1),
        r3 CHANGES (1 P0, 4 P1), r4 CHANGES (3 P0, 2 P1), r5 CHANGES (1 P0, 3 P1), r6 APPROVE (one P2:
        a duplicated unresolved-alias test, non-blocking). Every finding fixed test-first, one commit each.
  - [x] Conductor gates on the final HEAD: rust tests, check-admission-offline, check-admission,
        test-admission, test-image-receipt, check-binary-pins, scope-check, check-attribution all pass.
        `make vitest` locally: one unrelated timeout (`tests/parity/sql-smoke.test.ts`, the node health
        endpoint did not come up under host load); green in CI.
  - [x] CNPG lab, PostgreSQL 18 on operator 1.30.2: PITR, key rotation and S3 isolation passed (see above).
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.

## Review round 2

Fixes for `.h2a/REVIEW-L02B6-r2-chatgpt.md`, one commit per finding.

- [x] **P0 — RS scope bypass.** A binary the release surface names must resolve to an eligible
  (`release`) subject whose verdict is admitted; a registry pin alone no longer clears it. Every
  registry entry is resolved to the artifact row of its own pin's sha256, and the row's scope and
  verdict win over the registry's claim. `ruleReasons` reports `referenced-unadmitted:<id>:<scope>`
  (lab-only), `:blocked`, `:exception-received` (expired or undecided) and `:reference-pattern`
  (a mention its own patterns do not cover). The patterns are now evaluated, not copied: the
  committed `kubectl` pattern was `\bkubectl\b` and missed `guardKubectlCommand` in
  `packages/sentbase-cloudnative/src/platform/guard.ts`, so it became `\b[kK]ubectl\b`. Negative
  tests: lab-only entry, blocked verdict, lapsed exception, uncovered pattern, absent registry entry.
- [x] **P0 — expiry reconciliation.** `earliestReliedOnExpiry` validates our own image's expiry on
  its own, then takes the minimum over every source: our image, the reported earliest, and each
  exception. A reported earliest that is not that minimum refuses the receipt, and an
  `exception-received` own image with no expiry is refused even when a later exception is listed.
  The reviewer's exact case (own image 2027-03-08, reported 2027-03-08, list only 2027-06-01) now
  yields 2027-03-08 and is refused on that day; a reported June is refused as inconsistent.
- [x] **P1 — calendar dates.** `isUtcDay` round-trips through `Date`, so `2027-13-99`, `2027-00-00`,
  `2027-02-30` and `2027-04-31` are refused as an exception expiry, as our own image's expiry, as the
  reported earliest and as the injected verification day. `2028-02-29` passes.
- [x] **P1 — checksum provenance.** `CheckedPin` carries the download `url`, and `confirmsPin(text,
  sha256, url)` confirms a line only when its digest matches *and* the filename it names is the URL's
  artefact. An ARM64 line no longer confirms the AMD64 pin. `kubectl.sha256` is a filename-less
  single-digest document: it is honoured only for a URL that denotes the artefact directly, never for
  an archive other builds of which the publisher also ships. Live run: 2/2 confirmed.
- [x] **P1 — partial registry verification.** `pinsToCheck` throws on any registry problem, and
  `runBinaryPins` validates the registry before the first fetch, so one malformed entry plus one valid
  entry fails the step with no network call. Test asserts the fetcher is never invoked.
- [x] **P1 — time-dependent test.** The default-day test freezes the clock and covers both sides of
  the boundary: `2027-03-07` accepted, `2027-03-08` refused, independently of the real date.
- [x] **P2 — injected clock.** `verifyReceipt` resolves the verification day once and uses it for
  both the create step and the stored-expiry re-check; it no longer re-reads the real clock after
  `createReceipt` defaulted the day. Covered by a midnight-crossing test.

## CI fix (PR #63, first run)
- [x] The image job refused the receipt with "The admission status was computed for another source": `check-admission(-offline)` ran in the toolchain container without `GITHUB_SHA`, so the status carried `sourceSha: null`. `ADMISSION_RUN` passes `GITHUB_SHA` to both admission targets (Makefile, under `BR02-EX1`). Local check: the status now carries the HEAD commit. The `kill-matrix` failure on the same run is the known load flake of the OAuth contract suite (it passed in the parallel run).

## Lab evidence — PostgreSQL 18 on CNPG 1.30.2 (2026-12-08)
- [x] Local k3d CNPG lab on this branch (separate kubeconfig; default kubeconfig unchanged, 0 leftover container, lab volumes removed): cluster up, operator 1.30.2 install, PITR lab rendered with `ghcr.io/cloudnative-pg/postgresql:18-standard-trixie` (major 18), down. PITR `passed: true` (marker A recovered, marker B absent after the target time), key rotation `passed: true` (old key 403 after revoke, no pod restart), S3 isolation (reader PUT/foreign GET/LIST 403). Receipts kept outside the repository (`tmp/dossiers/cnpg-lane/lab-receipts-pg18/`).

## Review round 3

Fixes for `.h2a/REVIEW-L02B6-r3-chatgpt.md`, one commit per finding, test first.

- [x] **P0 — unverified binary admission.** `binaryBindings` no longer falls back to a declared
  verdict. `BinaryBinding` is a discriminated union: an entry either resolves to the artifact row of
  its own pin's digest — carrying that row's `scope` and `verdict` — or it resolves to nothing, has no
  verdict field to inherit, and is refused as `referenced-unadmitted:<id>:no-registered-artifact`.
  A `blocked` row is no subject, so it resolves to nothing as well. `CheckInput.binaryReferences` and
  `RuleContext.binaryReferences` now carry only the id and patterns the registry declares, so a caller
  has no admission value left to inject. The `referenced-unpinned` rule and `REQUIRED_BINARIES` list
  were removed: an absent registry entry is now the same refusal. Tests drive the real resolution
  (registry file → pin → artifact evidence → subject → row → binding) through `checkRegister`, with
  only the registry and the artifact evidence varying: admitted row, absent evidence, mismatched
  evidence, and the injected-binding case the review named.
- [x] **P1 — incomplete reference coverage.** `patternMisses` is gone. `ruleReasons` locates *every*
  whole-word occurrence of a binary's id, case-insensitively, and admits the file only when each one
  lies inside a match of the binary's own registry pattern; `occurrencesCovered` reports the file
  otherwise. Tests: a file whose `guardKubectlCommand` is covered but whose quoted `Kubectl` is not is
  refused, the same file under `\b[kK]ubectl\b` is admitted, and an unresolved entry is refused
  wherever it is named.
- [x] **P1 — missing expiry summary.** `earliestReliedOnExpiry` refuses a status whose exception list
  is non-empty and whose headline `earliestExpiry` is absent (`undefined` or `null`): the receipt is
  never left to derive an expiry the status never published. An empty list with no headline is still
  a conforming status. Test per case.
- [x] **P1 — checksum source binding.** `confirmsPin(text, sha256, url, checksumSource)` accepts a
  filename-less single-digest document only when `checksumSource` is exactly `<download URL>.sha256`,
  the document the publisher serves for that artefact. The test that accepted the same bare digest for
  both AMD64 and ARM64 URLs was replaced by one that refuses it, alongside a foreign `.sha256`, a
  directory URL and an archive URL. Live run: 2/2 pins confirmed, kubectl only through its own
  `kubectl.sha256`.
- [x] **P1 — unsafe default evaluation day.** `RuleContext.nowDay` is required by the type, and
  `ruleReasons` throws at runtime when it is not a finite day instead of defaulting to `0`. All
  callers pass the resolved day; a test asserts that an omitted or `undefined` day throws.
- [x] **P2 — clock regression test.** `verifyReceipt` resolves the day once and hands it to
  `createReceipt` in place of the caller's value, so the create step cannot read a second day. The new
  test instruments the clock and asserts that a full verification reads it exactly once.
- [x] **PARTIAL — incomplete status accepted.** The status fields the receipt requires are enumerated
  once, in `REQUIRED_STATUS_FIELDS` of `tools/image-receipt.mjs`, and a status missing or malforming
  any of them is refused before an expiry rule reads it:
  `sourceSha` (40-hex), `policySha256` and `verdictsSha256` (`sha256:<64-hex>`), `gate` (non-empty),
  `ourImage` (object with a string `verdict`). `earliestExpiry` and `exceptions` are not required on
  their own: their rules depend on the verdict and are enforced below. One test per field, plus a
  complete status that still passes and an incomplete one refused through `verifyReceipt` too.

## Review round 4

Fixes for `.h2a/REVIEW-L02B6-r4-chatgpt.md`, one commit per finding, test first.

- [x] **P0 — missing registry coverage.** `REQUIRED_BINARIES` is back in `tools/admission/check.ts`,
  independent of the registry: `s5cmd` and `kubectl` are the binaries the release surface hands over,
  and a required binary the registry does not pin is refused by name wherever the surface names it —
  `referenced-unadmitted:<id>:missing-registration` — whether the registry is empty or merely holds
  other entries. Refusals are now reported by id over the whole refused set, so a required binary with
  no binding is examined exactly like a resolved one. Restored regressions: required binary absent
  from a one-entry registry, every required binary absent from an empty registry, a required binary
  the surface never names stays admitted, and a caller-supplied id list cannot narrow the rule.
- [x] **P0 — pattern-only references ignored.** Detection is the union of two independent searches,
  so one cannot switch the other off: the name, found both as a whole word and inside a longer
  identifier (`guardKubectlCommand`), case-insensitively; and each pattern the registry declares.
  A refused binary is now reported by id over the whole refused set, so its registered patterns are
  evaluated exactly like its name — a pattern that reaches a reference the whole word misses is no
  longer an escape. `regexpValid` accepts the `(?i)` prefix RS already honours, instead of refusing a
  registry pattern the rule can evaluate. The committed `kubectl` pattern became
  `(?i)[A-Za-z0-9_$]*kubectl[A-Za-z0-9_$]*`, the identifier-spanning form that covers both spellings
  `packages/sentbase-cloudnative/src/platform/guard.ts` uses; the quoted `Kubectl` in the guard's
  error message became `Connection override refused`, so the surface names the binary only where the
  pattern covers it. Tests: a registered pattern reaching `kubectlCommand` with no whole-word name, a
  pattern wider than the id it stands for, and a pattern that matches nothing while the file still
  names the binary.
- [x] **P0 — incomplete expiry evidence.** `REQUIRED_STATUS_FIELDS` now carries the exception summary:
  `exceptions` (an array, possibly empty, each entry a named real day) and `earliestExpiry` (a real day
  or an explicit `null`). Both are required, so an omitted summary can no longer read as "nothing to
  bound". `earliestReliedOnExpiry` enforces the consistency of the pair: an empty list carries `null`,
  and a non-empty one carries exactly its own minimum — a later headline overstates the release's
  validity, an earlier one bounds it to a day no exception states, and both are refused as
  inconsistent. Tests: each field omitted, explicitly `undefined`, malformed list entries and headline
  types, the empty/null and non-empty/minimum consistent cases, and both inconsistent directions
  through `createReceipt` and `verifyReceipt`. The round-3 tests that drove the old absent-headline
  path now assert the pair the new rules require.
- [x] **P1 — incomplete occurrence coverage.** `occurrencesCovered` validates the whole span of every
  occurrence through `covers`, which admits an occurrence only inside a match that starts at or before
  it and ends at or after it. A pattern that reaches only a prefix (`kube`, or a match that begins
  earlier and stops inside the identifier) no longer covers anything. The half-covered-file test now
  drives a pattern that genuinely reaches one occurrence and not the other. Tests: three prefix-only
  patterns, a match straddling the start and stopping inside, and the enclosing pattern that admits
  the same file; the prefix case fails against the start-offset check and passes on the span check.
- [x] **P1 — misleading regression test.** The `guardKubectlCommand` test that claimed
  `\b[kK]ubectl\b` covered an identifier it never reaches is replaced. The new test separates the two
  properties: detection — a file whose only reference is the identifier, under a pattern that matches
  nothing, is refused; and coverage — the word-bounded pattern, a case-only pattern and the
  identifier-spanning pattern are each applied to the same file, only the last admitting it. The
  test fails under whole-word-only detection and passes with embedded-identifier detection.

## Review round 5

Fixes for `.h2a/REVIEW-L02B6-r5-chatgpt.md`, one commit per finding, test first.

- [x] **P0 — pattern-only references were measured against the whole file.** `ruleReasons` asked
  `covers(patterns, content, 0, content.length)`, i.e. for a match spanning the entire file, so a
  registered pattern matching an alias inside a larger body reached nothing unless the binary's own
  name also appeared. Pattern detection is now an independent existence check, `matchesAny`, under
  the flags the register records (`(?i)` honoured, global, non-empty match): a file references a
  refused binary when its name is mentioned anywhere **or** any of its registered patterns matches
  anywhere, and every such reference must still resolve to an admitted release row. Test first: a
  file calling the synthetic alias `objsync` inside a unit of code is refused while `s5cmd` is
  unresolved and accepted once it resolves; the test fails against the whole-file containment check.
- [x] **P1 — pattern-only regressions spelled the binary id.** Both fixtures contained
  `kubectlCommand` / `kctlWrapper`, so embedded-name detection alone passed them and the pattern was
  never exercised. They now declare synthetic aliases that name neither binary — `\bobjsync\b` for
  `s5cmd` inside a larger body, and `\btransferShim\b` for `kctl` — refused when unresolved, accepted
  when resolved. Verified: with the pattern half removed from `ruleReasons`, all three fail.
- [x] **P1 — headline expiry contract had been narrowed.** Round 4 made the headline the minimum of
  the exception list alone, so the reviewer's March image + June dependency + March headline was
  refused while a June headline passed despite the March image. `earliestReliedOnExpiry` again returns
  and enforces the global minimum over our own image expiry and every exception expiry; a headline
  later or earlier than that minimum is refused as inconsistent, an equal one accepted. The
  production status (`tools/admission/check.ts`) already writes that minimum, and the live
  `check-admission-offline` run still passes.
- [x] **P1 — the own-image regression normalized the narrowed contract.** The "never extend the
  receipt past our own image expiry" test is restored to its previous form instead of asserting the
  round-4 behaviour: March image, June dependency and March headline accepted and bound to March, a
  June headline refused. The round-4 fixtures that encoded an empty list under a March image now
  state the headline their sources imply.
