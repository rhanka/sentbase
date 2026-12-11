# docs: Migrate superpowers docs and handover into harness layout (ODB-GOV-15)

## Objective
Move `docs/superpowers/*` and `handover.md` to the harness layout (specs and
roadmaps under `docs/`, plans under `plan/`, the dated audit and handover kept
as dated docs under `docs/`), verify every cited commit SHA against this
repository, update inbound path references, and guard relative markdown links
under `docs/` and `plan/` with a vitest test.

## Scope / Guardrails
- Scope limited to the moved documents, their inbound references, the new
  link guard test, and this file.
- Make-only workflow; branch work in worktree `tmp/docsmig`.
- Commits via `make commit`; no AI/agent attribution (hook + CI).
- Zero Python. All new text in English.
- Mentions of `tools/pgbench-runner.sh` are not touched (another lane ports it).
- `.track/` is never touched.

## Branch Scope Boundaries (MANDATORY)
- **Allowed Paths (implementation scope)**:
  - `BRANCH.md`
  - `handover.md`
  - `docs/superpowers/**`
  - `docs/specs/**`
  - `docs/roadmap/**`
  - `docs/audits/**`
  - `docs/handover-2026-06-15.md`
  - `docs/studies/cloudnative-boundary-and-packages-2026-11.md`
  - `plan/**`
  - `tests/tools/**`
- **Forbidden Paths (must not change in this branch)**:
  - `Makefile`
  - `Cargo.toml`
  - `.github/workflows/**`
  - `.githooks/**`
  - `LICENSE`
- **Conditional Paths (allowed only with explicit exception when not already listed in Allowed Paths)**:
  - `package.json`
  - `package-lock.json`
  - `tools/**`
- **Exception process**:
  - Declare exception ID `BRxx-EXn` in `## Feedback Loop` before touching any conditional/forbidden path.
  - Include reason, impact, and rollback strategy.

## Feedback Loop
- subagent/agent: `blocked` / `deferred` / `cancelled` / `attention`
- conductor/owner: `clarification` / `acknowledge` / `refuse`

## Plan / Todo (lot-based)
- [x] **Lot 0 — Baseline and constraints**
  - [x] Confirm worktree `tmp/docsmig` on branch `docs/harness-docs-migration` and read `rules/MASTER.md`, `harness.profile.json`, `plan/` and `docs/` layout.
  - [x] Confirm scope boundaries; no `BRxx-EXn` exception needed.
- [x] **Lot 1 — Migrate documents to harness locations**
  - [x] Move `docs/superpowers/specs/*.md` to `docs/specs/`.
  - [x] Move `docs/superpowers/roadmaps/*.md` to `docs/roadmap/`.
  - [x] Move `docs/superpowers/plans/*.md` to `plan/`.
  - [x] Move `docs/superpowers/audits/*.md` to `docs/audits/` (dated audit kept as a dated doc).
  - [x] Move `handover.md` to `docs/handover-2026-06-15.md`.
  - [x] Record the rename list for the conductor in `.h2a/REPORT.md`.
  - [x] Note: `f355f51` touches 21 files and stays as is as a single move
    commit (with the one wording edit declared in Lot 2); the 10-15 file
    guidance in `rules/MASTER.md` is recorded here as exceeded for it.
- [x] **Lot 2 — Verify SHAs and update inbound references**
  - [x] Check every cited commit SHA in the moved documents with `git cat-file -e`; all resolved in the local checkout, but see review round 3: `2668bb6` and `c258467` exist only in the archived `rhanka/opendb` repository, not in `rhanka/sentbase`, so local resolution was not a valid reachability check.
  - [x] Update every inbound path reference to the old locations (repository grep, excluding `.track/`).
  - [x] Fix the one pre-existing broken relative link under `docs/` (outside-repository target in `docs/studies/cloudnative-boundary-and-packages-2026-11.md`).
  - [x] Declare the wording edit in
    `docs/audits/2026-05-14-sentropic-substitution-gap.md` (line 95,
    included in `f355f51`): a single-adjective change that accompanied
    the move, recorded here as an editorial edit rather than a
    rename-only change.
- [x] **Lot 3 — Markdown link guard**
  - [x] Add `tests/tools/markdown-links.test.ts` failing on broken relative markdown links under `docs/` and `plan/`.
- [x] **Lot 4 — Final validation**
  - [x] `make lint`
  - [x] `make check-ts`
  - [x] `make vitest MAXWORKERS=2`
  - [x] `make check-no-python`
  - [x] `make scope-check`
  - [ ] PR body = this `BRANCH.md`; CI green on the PR.
  - [ ] Owner sign-off; remove `BRANCH.md` in the last commit before merge.

## Review round 1 (DeepSeek)
- [x] P1 `docs/handover-2026-06-15.md`: replaced the quoted push-log block
  with a pointer to `git log --oneline 912a841~9..912a841`;
  `docs/bench/bench-concurrent-2026-06-04.md` untouched.
- [x] P2 audit wording: declared in Lot 2 above.
- [x] P2 `stripCode`: indented fences are stripped, and only closed fence
  blocks are removed so the tail after an unclosed fence stays checked;
  fixture tests added for unclosed and indented fences.
- [x] P2 out-of-root destinations: policy stated in a comment in
  `tests/tools/markdown-links.test.ts` and pinned by a fixture test;
  angle-bracket and reference-definition forms also pinned by fixtures.
- [x] P2 guard reach: the test is renamed to state that it checks
  markdown link destinations only, not code-span citations.
- [x] P2 process: the 21-file commit `f355f51` stays as is and is noted
  in Lot 1; the earlier checkboxes landing together in `497038a` are
  noted here, and this fix carries its `BRANCH.md` updates in the same
  commit as the work they record.

## Review round 2 (DeepSeek)
- [x] P1 `docs/handover-2026-06-15.md`: the push log is now stated as
  historical (`opendb` `main` before the 2026-06 purge, tip `912a841`
  not published); readers were pointed to `2668bb6` and `c258467` (superseded by round 3), with no commit subject quoted.
- [x] P2 `stripCode` in `tests/tools/markdown-links.test.ts`: CRLF is
  normalised before splitting, fence opening indent is limited to
  0-3 spaces, the blockquote-fence policy is stated in the comment,
  and CRLF and four-space indented-code fixtures are added.

## Review round 3 (ChatGPT)
- [x] P1 `docs/handover-2026-06-15.md`: `2668bb6` and `c258467` exist only in
  the archived `rhanka/opendb` repository (the history import rewrote SHAs);
  they are now cited by full SHA with `https://github.com/rhanka/opendb/commit/<sha>`
  links and stated as not in this repository. Full SHAs:
  `2668bb6c1b8af39e2155d1d5c6a9c17bd6938183`,
  `c2584676e7ce0ee464afc9088e032b7f5caa55d7`; no subject quoted.
- [x] P2 fence closing indent limited to 0-3 spaces; fixture added.
- [x] P2 single-quoted titles and balanced-parenthesis destinations parsed; fixtures added.
- [x] P2 verification record in Lot 2 and round 2 corrected (local resolution is not reachability).

## Review round 4 (ChatGPT)
- Round 3 verification: the handover SHAs and the fence-closing indentation are
  confirmed fixed; single-quoted titles and balanced-parenthesis destinations
  were only partially fixed, which the two items below complete.
- [x] P2 `tests/tools/markdown-links.test.ts`: `[link](./missing(a(b)).md)`
  matched nothing, so the guard passed silently. Inline destinations are now
  parsed with a depth counter instead of a pattern: parentheses must balance,
  so a nested destination is one destination. Fixture added, plus a valid
  nested destination so the parser is shown not to over-report.
- [x] P2 `tests/tools/markdown-links.test.ts`: `[link](./missing.md 'It\'s missing')`
  matched nothing because the title stopped at the escaped apostrophe. Title
  parsing now honours backslash escapes for `"..."`, `'...'` and `(...)`.
  Fixtures added for an escaped apostrophe and an escaped double quote.
