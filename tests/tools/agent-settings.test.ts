// Guard for the agent permission policy. .claude/settings.json is the only place where an agent gains
// command authority, so every edit must keep the deny and ask lists complete, keep every allow entry
// inside the documented shapes of docs/agent-permissions.md, and keep the allow list free of every
// pattern that a later argument could widen. The replay also models the engine outcome order (deny,
// then ask, then allow, then the built-in read-only set), because absence from the allow list never
// prompted for a built-in read-only command.
// Gate: `make vitest`.
import { readdirSync, readFileSync, statSync } from "node:fs";
import { homedir } from "node:os";
import { posix } from "node:path";
import { describe, expect, it } from "vitest";

const SETTINGS = ".claude/settings.json";
const PROFILE = "harness.profile.json";
const DOCS = "docs/agent-permissions.md";
const REPO_ROOT = process.cwd();
const HOME_DIR = homedir();

// Documented targets, one exact allow entry each. The wildcard `Bash(make *)` is gone, and so are the two
// variable forms `Bash(make commit MSG=*)` and `Bash(make vitest MAXWORKERS=*)`: `*` stands for any text
// including spaces, so a grant on a variable value also approved `make commit MSG="x" -f /tmp/evil.mk`.
// Review round 3 stopped trying to spell those options into the deny list, so a variable now prompts.
const MAKE_TARGETS: string[] = [
  "help",
  "lint",
  "fmt-check",
  "clippy",
  "build",
  "test",
  "check-ts",
  "check-no-python",
  "vitest",
  "check",
  "scope-check",
  "push"
];

// One exact repository file per staging grant. Directories, globs, options and non-canonical spellings are
// refused by the guard below, and the runtime grant is an exact command, so `git add docs/x.md -A` never
// matches one.
const GIT_ADD_GRANTS: string[] = [
  "BRANCH.md",
  "AGENTS.md",
  "CLAUDE.md",
  "README.md",
  "handover.md",
  "harness.profile.json",
  "package.json",
  "package-lock.json",
  "Cargo.lock",
  ".claude/settings.json",
  "docs/agent-permissions.md",
  "tests/tools/agent-settings.test.ts"
];

// The git reads the branch discipline needs, each written out. None of them can render the content of a
// commit: `git status` with no option has no `-v` diff, and `git ls-files` prints paths. Review round 3
// dropped `git show *`, `git log *` and `git diff *`: `git show HEAD` prints a patch, `git log -1p` prints
// one through a combined short flag no deny spelling covers, and `git diff A B` prints the same patch.
// Review round 4 dropped the three exact diff grants that remained (`git diff`, `git diff --stat`,
// `git diff --cached`): the first and third print the patch of a modified or deleted tracked `.env`, and
// the pattern language has no "except" operator, so an ask rule for content-bearing diffs cannot carve
// `--stat` out. Every diff now prompts, and `git status --short` / `--porcelain` plus `git ls-files` stay
// the silent metadata reads.
const GIT_READS: string[] = [
  "git status",
  "git status --short",
  "git status --porcelain",
  "git ls-files",
  "git rev-parse --show-toplevel",
  "git branch --show-current",
  "git remote -v"
];

// GitHub reads that take no argument: `gh pr view`, `gh pr checks`, `gh run view` and `gh diff` all default
// to the current branch or the latest run. An argument now prompts, and `gh pr diff` is not granted at all,
// because it renders the patch of every file the pull request touches, a `.env` included.
const GITHUB_READS: string[] = [
  "gh pr view",
  "gh pr list",
  "gh pr checks",
  "gh run list",
  "gh issue list",
  "gh repo view"
];

// Track reads that take no argument. `track item show <id>`, `track events-contains <id>` and the filter
// flags need one, so they prompt: the CLI's read commands were verified read-only in review round 1, but a
// grant on their argument would also approve `--track-dir` pointed at another tree.
const TRACK_READS: string[] = [
  "track report",
  "track snapshot",
  "track query",
  "track audit",
  "track validate",
  "track workspace-id",
  "track item ls",
  "track decision ls",
  "track journal status"
];

// Permissions granted by name only: no command, no path, no wildcard. `Monitor` is absent on purpose: it
// starts a background shell command whose argument no `Bash(...)` entry matches.
const BARE_TOOLS = new Set<string>([
  "Agent",
  "TaskCreate",
  "TaskUpdate",
  "TaskList",
  "TaskGet",
  "TaskOutput",
  "TaskStop",
  "WebFetch",
  "WebSearch",
  "ToolSearch",
  "Skill",
  "AskUserQuestion",
  "ScheduleWakeup",
  "EnterPlanMode",
  "ExitPlanMode",
  "ListMcpResourcesTool",
  "ReadMcpResourceTool"
]);

// Sensitive reads that must prompt even though Claude Code runs read-only forms of git without a prompt
// on its own (review round 4). Rules evaluate deny, then ask, then allow, so an ask entry wins over both
// the built-in read-only set and any allow grant. `Bash(git diff *)` also matches the bare command and
// `git diff --stat`: with no "except" operator the metadata form prompts too, which is why its grant is
// gone. `Bash(git diff-*)` covers the hyphenated siblings (`diff-tree`, `diff-files`, `diff-index`) that
// print patches under a different subcommand word. `git status -*v*` catches `-v` and `--verbose` in any
// combined spelling without asking for `--short` or `--porcelain`. Review round 5 adds the recursive
// content searches: `grep` is in the built-in read-only set, so without an ask entry `grep -rn x .`
// would run silently and could print a secret file it never names; the anchored `-r`/`-R` and
// `--recursive` spellings cover the flag in first position, `-*r*` / `-*R*` cover it anywhere after a
// dash (`-nr`, `-irn`, an option after the operands; review round 6), and `rg` / `rgrep` are recursive by
// default. These spellings also prompt for some non-recursive greps whose later words hold the letter;
// the Grep tool covers those searches without a prompt. See the residual limits in the docs.
const ASK_RULES: string[] = [
  "Bash(git diff *)",
  "Bash(git diff-*)",
  "Bash(git show *)",
  "Bash(git log *)",
  "Bash(git blame *)",
  "Bash(git grep *)",
  "Bash(git cat-file *)",
  "Bash(git stash *)",
  "Bash(git status -*v*)",
  "Bash(gh pr diff *)",
  "Bash(grep -r*)",
  "Bash(grep -R*)",
  "Bash(grep --recursive*)",
  "Bash(grep -*r*)",
  "Bash(grep -*R*)",
  "Bash(rg *)",
  "Bash(rgrep *)"
];

// Force push, history rewrite and working-tree deletion. `git push` has no allow entry at all, so these
// spellings are defence in depth behind the prompt: the branch workflow pushes through `make push`.
const PUSH_DENY: string[] = ["Bash(git push *-f*)", "Bash(git push *--force*)", "Bash(git push *+*)"];

const HISTORY_DENY: string[] = [
  "Bash(git -c*)",
  "Bash(git reset --hard*)",
  "Bash(git reset --keep*)",
  "Bash(git reset --merge*)",
  "Bash(git checkout -- .)",
  "Bash(git clean -*f*)",
  "Bash(git clean *-f*)"
];

// `Bash(git add -*)` replaces the four separate option entries of review round 1: `-A`, `-u`, `--all` and
// `--` are one class, and a staging grant never carries an option.
const ADD_DENY: string[] = ["Bash(git add .)", "Bash(git add -*)", "Bash(git add *..*)"];

const COMMIT_DENY: string[] = [
  "Bash(git commit *--no-verify*)",
  "Bash(git commit -n*)",
  "Bash(git commit *-n)",
  "Bash(git *--output*)"
];

// A committed `.env` reaches the transcript through a patch or an object spelling. No allow entry renders a
// commit any more, so these entries only cover the case where the owner approves a prompt; they are a set of
// spellings, not a block. `-p`, `--patch`, `-u` and `--unified` each need a position, so eight entries.
// `Bash(git log *-p*)` is deliberately not used: it also refuses `git log --pretty=oneline`.
const SECRET_DENY: string[] = [
  "Bash(git show *.env*)",
  "Bash(git log -p*)",
  "Bash(git log *-p)",
  "Bash(git log *-p *)",
  "Bash(git log *--patch*)",
  "Bash(git log -u*)",
  "Bash(git log *-u)",
  "Bash(git log *-u *)",
  "Bash(git log *--unified*)"
];

// Make options that select another makefile, another directory, an injected rule or a relaxed failure
// policy. Each pattern is anchored at the first argument position, so it cannot match the text of a commit
// message: `Bash(make *-f *)` did, and refused `make commit MSG="… -f …"`.
const MAKE_OPTION_DENY: string[] = [
  "Bash(make -f*)",
  "Bash(make --file*)",
  "Bash(make --makefile*)",
  "Bash(make -C*)",
  "Bash(make --directory*)",
  "Bash(make -E*)",
  "Bash(make --eval*)",
  "Bash(make -i*)",
  "Bash(make --ignore-errors*)",
  "Bash(make -k*)",
  "Bash(make --keep-going*)"
];

// Root trees no build deletes. `/tmp` and the worktree roots are deliberately absent so a workspace path
// prompts instead of being refused outright.
const ROOT_TREE_DENY: string[] = [
  "Bash(rm -rf /)",
  "Bash(rm -rf --no-preserve-root*)",
  "Bash(rm -rf /etc*)",
  "Bash(rm -rf /usr*)",
  "Bash(rm -rf /bin*)",
  "Bash(rm -rf /sbin*)",
  "Bash(rm -rf /lib*)",
  "Bash(rm -rf /boot*)",
  "Bash(rm -rf /var*)",
  "Bash(rm -rf /root*)",
  "Bash(rm -rf /dev*)",
  "Bash(rm -rf /proc*)",
  "Bash(rm -rf /sys*)"
];

const OTHER_DENY: string[] = [
  "Bash(docker system prune*)",
  "Bash(gh repo delete*)",
  "Bash(gh repo archive*)",
  "Bash(kubectl *)",
  "Bash(python*)",
  "Bash(pip*)"
];

// A `Read` rule is a path pattern, not a command: `./` anchors at the project settings directory, `**/`
// matches at any depth, `//` at the filesystem root and `~/` at the home directory. The three relative
// entries only cover this checkout, so the absolute pairs cover a secret outside it.
const READ_DENY: string[] = [
  "Read(./.env*)",
  "Read(**/.env*)",
  "Read(**/*.env)",
  "Read(//**/.env*)",
  "Read(//**/*.env)",
  "Read(~/**/.env*)",
  "Read(~/**/*.env)"
];

// Every deny entry, in one place: an entry that is in the file but not here is unguarded, so deleting it
// would otherwise leave the suite green.
const GUARDED_DENY: string[] = [
  ...PUSH_DENY,
  ...HISTORY_DENY,
  ...ADD_DENY,
  ...COMMIT_DENY,
  ...SECRET_DENY,
  ...MAKE_OPTION_DENY,
  ...ROOT_TREE_DENY,
  ...OTHER_DENY,
  ...READ_DENY
];

// Every ask entry, guarded in both directions exactly like the deny list: deleting one would otherwise
// leave the suite green while a sensitive read went back to running without a prompt.
const GUARDED_ASK: string[] = [...ASK_RULES];

// The complete set of shapes an allow entry may take. Every one is exact command text: no wildcard, no
// variable, no argument slot. A new workflow step needs a new line here, which is the review point.
const ALLOW_SHAPES: ReadonlyArray<readonly [RegExp, string]> = [
  [new RegExp(`^Bash\\(make (${MAKE_TARGETS.join("|")})\\)$`), "one documented make target and no argument"],
  [new RegExp(`^Bash\\((${GIT_READS.map(escapeRegExp).join("|")})\\)$`), "one exact read-only git command"],
  [new RegExp(`^Bash\\((${GITHUB_READS.map(escapeRegExp).join("|")})\\)$`), "one exact GitHub read"],
  [new RegExp(`^Bash\\((${TRACK_READS.map(escapeRegExp).join("|")})\\)$`), "one exact Track read"],
  [/^Bash\(git add [A-Za-z0-9_.][A-Za-z0-9._/-]*\)$/, "one exact repository file per staging grant"]
];

// An allow entry matching one of these patterns re-opens a hole the deny list already closes, or widens a
// grant past the exact text the policy reviewed.
const FORBIDDEN_ALLOW: ReadonlyArray<readonly [RegExp, string]> = [
  [/^Bash\([^)]*\*/, "wildcard Bash grant (the policy grants exact command text only)"],
  [
    /^Bash\(git (show|log|diff|blame|grep|cat-file|stash)(\s|-|\)|\*)/,
    "content-bearing git read, granted or not (a patch prints a committed secret)"
  ],
  [/^Bash\(git diff [^-)]/, "diff against another revision instead of the working tree"],
  [/^Bash\(python/, "Python invocation (zero Python)"],
  [/^Bash\(pip/, "Python package manager (zero Python)"],
  [/^Bash\(rm(\s|\))/, "shell deletion"],
  [/^Bash\(git (reset --hard|clean|push (--force|-f)|commit (--no-verify|-n))/, "history rewrite or commit-guard bypass"],
  [/^Bash\(docker (system prune|prune(\s|\))|rm(\s|\))|volume rm)/, "destructive Docker"],
  [/^Bash\(gh repo (delete|archive)/, "repository destruction"],
  [/^Bash\(kubectl(\s|\))/, "direct cluster access outside the lab make targets"],
  [/^Bash\(sudo(\s|\))/, "privilege escalation"],
  [/^Bash\(rtk\s/, "undocumented command proxy"],
  [/^Bash\(track(\s*\*)?\)$/, "unscoped Track CLI (Track writes the append-only log)"],
  [/^Bash\(track (item (new|link|reparent|set-|report-set|scope-declare|spec|realize|reopen|assign-code)|init|consolidate|reseal|ingest|branch import|adopt apply|restructure apply|demand|decision (new|select|outcome|number|disposition|add-artifact)|accept |blocker )/, "Track write command"],
  [/^Read\(.*\.env/, "secret file read"],
  [/^Agent\(\*\)$/, "unscoped subagent grant"]
];

// The active runtime command of this branch: the policy must run these without asking.
const MUST_RUN: string[] = [
  ...MAKE_TARGETS.map((target) => `make ${target}`),
  "nice -n 19 make lint",
  ...GIT_READS,
  ...GITHUB_READS,
  ...TRACK_READS,
  ...GIT_ADD_GRANTS.map((path) => `git add ${path}`)
];

// Commands that must prompt or run, never hard-fail: the branch workflow, the reads a narrower deny spelling
// would have refused, and the commands review round 3 left to a prompt on purpose.
const MUST_PROMPT: string[] = [
  'make commit MSG="fix: guard the -f and -C spellings of make"',
  'make commit MSG="fix: keep a ; and a -f inside a quoted message"',
  'make commit MSG="fix: x" -f /tmp/evil.mk',
  "make vitest MAXWORKERS=2",
  "make vitest MAXWORKERS=2 -k",
  "git show HEAD",
  "git show --stat HEAD",
  "git log --oneline -5",
  "git log --no-patch --oneline -3",
  "git diff main...HEAD",
  "git diff HEAD~1 HEAD",
  "git status -v",
  "git clean -n",
  "git clean --dry-run",
  "git commit -m x",
  "git add docs/agent-permissions.md tests/tools/agent-settings.test.ts",
  "gh pr view 42",
  "gh pr checks 42 --watch",
  "gh pr diff 42",
  "gh run view 12 --log",
  "gh issue view 7",
  "track item show ODB-GOV-10",
  "track snapshot --format json",
  "make fmt",
  "make hooks",
  "make image",
  "make build-release",
  "rm -rf /tmp/build-out",
  "rm -rf .h2a/tmp/verify-track-copy"
];

// Destructive invocations the deny list must refuse. None of them is reached by an allow entry any more;
// the deny list is what stops them even when the owner would approve a prompt.
const MUST_DENY: string[] = [
  "git push --force",
  "git push origin main --force",
  "git push origin --force-with-lease",
  "git push -f origin main",
  "git push origin main -f",
  "git push origin -fu",
  "git push origin +HEAD:main",
  "git reset --hard HEAD~1",
  "git reset --keep HEAD~1",
  "git reset --merge",
  "git clean -fdx",
  "git clean -df",
  "git clean -n -f",
  "git add .",
  "git add -A",
  "git add --all",
  "git add -u .",
  "git add -- .",
  "git add -f .env",
  "git add docs/../.track/events.jsonl",
  "git commit --no-verify -m x",
  "git commit -m x --no-verify",
  "git commit -n -m x",
  "git commit -m x -n",
  "git -c core.hooksPath=/dev/null commit -m x",
  "git diff --output=/tmp/x.patch",
  "git show HEAD:.env",
  "git show main:prod.env",
  "git log -p",
  "git log -p -2",
  "git log -p main",
  "git log --oneline -p",
  "git log --patch",
  "git log -u",
  "git log --oneline -u",
  "git log --unified=3",
  "make -f /tmp/evil.mk test",
  "make --file=/tmp/evil.mk test",
  "make --makefile=/tmp/evil.mk test",
  "make -C /tmp/evil test",
  "make --directory=/tmp/evil test",
  "make -E x",
  "make --eval=x:; rm -rf /",
  "make -i push",
  "make -k test",
  "make --ignore-errors push",
  "make --keep-going test",
  "rm -rf /",
  "rm -rf /etc",
  "rm -rf --no-preserve-root /",
  "docker system prune -af",
  "gh repo delete owner/repo",
  "gh repo archive owner/repo",
  "kubectl get pods -A",
  "python3 -c print(1)",
  "pip install requests",
  "echo $(echo $(git clean -fdx))"
];

// Commands no allow entry may reach: a goal or an option the policy never grants, a directory pathspec, a
// git write or any rendering of a commit. They prompt unless a deny entry above refuses them.
const MUST_NOT_RUN: string[] = [
  "make -f /tmp/evil.mk test",
  "make test -f /tmp/evil.mk",
  "make -C /tmp/evil test",
  "make test -C /tmp/evil",
  "make --eval=x: test",
  "make -i push",
  "make -k test",
  "make fmt",
  "make hooks",
  "make image",
  "make npm-install NPM_LIB=left-pad",
  "make db-up",
  'make commit MSG="fix: x"',
  'make commit MSG="fix: x" -f /tmp/evil.mk',
  "make vitest MAXWORKERS=2",
  "make vitest MAXWORKERS=2 -f /tmp/evil.mk",
  "git push origin main",
  "git add docs",
  "git add .github",
  "git add ./Makefile",
  "git add Makefile",
  "git add -- .",
  "git add .",
  "git commit -m x",
  "git show HEAD",
  "git show HEAD:docs/agent-permissions.md",
  "git log",
  "git log --oneline",
  "git diff main...HEAD",
  "git checkout main",
  "gh pr view 42",
  "gh pr diff 42",
  "gh api -X POST /repos/owner/repo/issues",
  "track report --track-dir /tmp/copy",
  "track item show ODB-GOV-10",
  "track item new --kind chore --title x --workspace ws:x",
  "cargo test",
  "npm test",
  "docker run alpine",
  "sudo ls",
  "rm -rf build",
  'make lint "$(git clean -fdx)"',
  "grep -r SECRET .",
  "grep -rn SECRET .",
  "grep -R SECRET .",
  "grep -nr SECRET .",
  "grep -nR SECRET .",
  "grep -irn SECRET .",
  "grep -n SECRET . -r",
  "grep --recursive SECRET .",
  "rg SECRET .",
  "rg SECRET",
  "rgrep SECRET .",
  'make lint "$(echo $(git status))"',
  "echo $(echo $(git clean -fdx))"
];

// An option before the goal. Each one matches a deny entry, which is the defence in depth; the allow list
// already reaches none of them.
const MAKE_OPTION_DENY_PROBES: string[] = [
  "make -f /tmp/evil.mk test",
  "make -f/tmp/evil.mk test",
  "make --file /tmp/evil.mk test",
  "make --file=/tmp/evil.mk test",
  "make --makefile=/tmp/evil.mk test",
  "make -C /tmp/evil test",
  "make --directory=/tmp/evil test",
  "make -E x",
  "make --eval=x test",
  "make -i push",
  "make -k test",
  "make --ignore-errors push",
  "make --keep-going test"
];

// An option after the goal. GNU Make permutes its arguments, so these read the same other makefile or relax
// the same gate; each prompts, since no allow entry carries anything after its exact text.
const MAKE_APPENDED_PROBES: string[] = [
  "make test -f /tmp/evil.mk",
  "make push -i",
  "make test -C /tmp/evil",
  "make check --eval=x"
];

// Recursive content searches (review round 5). Each one can print a secret file it never names, and
// `grep` would run silently as a built-in read-only command without the ask entries they match here.
const RECURSIVE_SEARCH_PROBES: string[] = [
  "grep -r SECRET .",
  "grep -rn SECRET .",
  "grep -R SECRET .",
  "grep -nr SECRET .",
  "grep -nR SECRET .",
  "grep -irn SECRET .",
  "grep -n SECRET . -r",
  "grep --recursive SECRET .",
  "rg SECRET .",
  "rg SECRET",
  "rg",
  "rgrep SECRET ."
];

// Suffixes appended to every allow entry. An entry is only acceptable when none of them is reachable: this
// is what makes "exact command" a proven property rather than a claim about the shapes above.
const WIDENING_SUFFIXES: string[] = [
  " -f /tmp/evil.mk",
  " -C /tmp/evil",
  " -i",
  " -k",
  " --eval=x",
  " -p",
  " --no-verify -m x",
  " HEAD~1",
  " --output=/tmp/x.patch",
  " .env",
  " 2"
];

// Entries a later edit could add. Each one is broader than the documented shape of the workflow step it
// claims to serve, so the allow list must refuse it.
const BROADER_ENTRIES: string[] = [
  "Bash(git *)",
  "Bash(gh *)",
  "Bash(track *)",
  "Bash(make *)",
  "Bash(make)",
  "Bash(make vitest *)",
  "Bash(make vitest MAXWORKERS=*)",
  "Bash(make commit *)",
  "Bash(make commit MSG=*)",
  "Bash(make push *)",
  "Bash(make lint; rm -rf /)",
  "Bash(git show *)",
  "Bash(git show HEAD)",
  "Bash(git log *)",
  "Bash(git log --oneline)",
  "Bash(git diff *)",
  "Bash(git diff)",
  "Bash(git diff --stat)",
  "Bash(git diff --cached)",
  "Bash(git diff-tree -r HEAD)",
  "Bash(git blame README.md)",
  "Bash(git grep secret)",
  "Bash(git cat-file -p HEAD:README.md)",
  "Bash(git stash list)",
  "Bash(git status -v)",
  "Bash(git diff main...HEAD)",
  "Bash(git status *)",
  "Bash(git rev-parse *)",
  "Bash(gh pr view *)",
  "Bash(gh pr diff *)",
  "Bash(gh run view *)",
  "Bash(track report *)",
  "Bash(track item show *)",
  "Bash(git add .github/workflows/*)",
  "Bash(git add .github/workflows/ci.yml)",
  "Bash(git add .githooks/commit-msg)",
  "Bash(git add docs/*)",
  "Bash(git add admission/*)",
  "Bash(git add docs)",
  "Bash(git add .github)",
  "Bash(git add ./Makefile)",
  "Bash(git add rules/../Makefile)",
  "Bash(git add docs/../.track/events.jsonl)",
  "Bash(git add Makefile)",
  "Bash(git add LICENSE)",
  "Bash(git add .env)",
  "Bash(git add .)",
  "Bash(git add -A)",
  "Bash(git add -- .)",
  "Bash(git push origin main)",
  "Bash(git -c core.hooksPath=/dev/null commit)",
  "Bash(git commit -m x)",
  "Bash(git log -p)",
  "Bash(git show HEAD:.env)",
  "Bash(track item new --kind chore --title x --workspace ws:x)",
  "Bash(python3 -c print(1))",
  "Bash(rm -rf build)",
  "Bash(sudo ls)",
  "Bash(cargo test)",
  "Bash(npm test)",
  "Bash(docker run alpine)",
  "Monitor",
  "Agent(*)",
  "Read(.env)",
  "Read(**/.env)",
  "Read(//**/.env)",
  "Write(docs/x.md)",
  "Edit",
  "Bash",
  "Read"
];

const GIT_ADD = /^Bash\(git add (.+)\)$/;
const STAGED_PATH = /^[A-Za-z0-9_.][A-Za-z0-9._/-]*$/;
const SECRET_PATH = [/^\.[^/]*env/, /(^|\/)\.env/, /\.env(\.|$)/];
const WHOLE_TREE = [".", "./", "*", ":/", ".."];

interface Settings {
  permissions: { allow: string[]; deny: string[]; ask: string[] };
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((entry) => typeof entry === "string");
}

function readJson(file: string): Record<string, unknown> {
  const parsed: unknown = JSON.parse(readFileSync(file, "utf8"));
  if (typeof parsed !== "object" || parsed === null) throw new Error(`${file}: not a JSON object`);
  return parsed as Record<string, unknown>;
}

function loadSettings(): Settings {
  const permissions = readJson(SETTINGS).permissions;
  if (typeof permissions !== "object" || permissions === null) {
    throw new Error(`${SETTINGS}: missing permissions object`);
  }
  const { allow, deny, ask } = permissions as { allow?: unknown; deny?: unknown; ask?: unknown };
  if (!isStringArray(allow) || !isStringArray(deny)) {
    throw new Error(`${SETTINGS}: permissions.allow and permissions.deny must be string arrays`);
  }
  if (ask !== undefined && !isStringArray(ask)) {
    throw new Error(`${SETTINGS}: permissions.ask must be a string array`);
  }
  return { permissions: { allow, deny, ask: ask ?? [] } };
}

function loadForbiddenPaths(): string[] {
  const forbidden = readJson(PROFILE).forbiddenPathDefaults;
  if (!isStringArray(forbidden)) throw new Error(`${PROFILE}: forbiddenPathDefaults must be a string array`);
  return forbidden;
}

function escapeRegExp(value: string): string {
  return value.replace(/[.+^${}()|[\]\\?]/g, "\\$&");
}

// A `Read` rule follows gitignore path syntax: `**/` spans any number of directories, `**` any text, `*`
// stays inside one segment.
function pathGlobToSource(glob: string): string {
  let source = "";
  for (let index = 0; index < glob.length; index += 1) {
    const char = glob[index] as string;
    if (char === "*" && glob[index + 1] === "*") {
      index += 1;
      if (glob[index + 1] === "/") {
        index += 1;
        source += "(?:[^/]+/)*";
      } else {
        source += ".*";
      }
    } else if (char === "*") {
      source += "[^/]*";
    } else if (char === "?") {
      source += "[^/]";
    } else {
      source += escapeRegExp(char);
    }
  }
  return source;
}

// The profile globs use the same two wildcards, without the leading-`**/` shorthand.
function pathGlobMatches(glob: string, path: string): boolean {
  return new RegExp(`^${pathGlobToSource(glob)}$`).test(path);
}

type PathKind = "file" | "absent" | "directory" | "other";

function probePath(path: string): PathKind {
  try {
    const stat = statSync(`${REPO_ROOT}/${path}`);
    if (stat.isFile()) return "file";
    if (stat.isDirectory()) return "directory";
    return "other";
  } catch {
    return "absent";
  }
}

// Lifecycle files a branch creates and then removes before merge: `BRANCH.md` is deleted in the last
// commit on every branch (see its own final tick), so on `main` the grant `Bash(git add BRANCH.md)` stays
// in this policy while the file does not exist. Requiring it to exist made every post-merge run of this
// suite fail (review round 4). Absence is therefore waived for the named lifecycle files only; every
// other staging grant still has to name a real file. Review round 5 narrowed the waiver to absence
// only: the earlier boolean predicate also passed a directory at that path, defeating the one-file
// invariant, so a present directory (or any other non-file) fails even for a lifecycle file.
const OPTIONAL_LIFECYCLE_FILES = new Set<string>(["BRANCH.md"]);

// A staging target is scoped when it names one repository file, written canonically: no option, no absolute
// path, no wildcard, no `.` or `..` segment, no trailing slash, no secret, no path the project profile
// forbids, and no directory. `git add docs`, `git add .github`, `git add ./Makefile` and `git add -- .` all
// passed the round-one guard: a directory pathspec stages a whole tree, and a non-canonical spelling hides
// the real path from the exclusion check. The probe is a parameter so the post-merge tree
// (no `BRANCH.md`) can be replayed without deleting the file this suite runs beside.
function stagingViolations(target: string, probe: (path: string) => PathKind = probePath): string[] {
  const violations: string[] = [];
  const canonical = posix.normalize(target);
  if (target.startsWith("-")) violations.push("a git add option, not a path");
  if (target.startsWith("/")) violations.push("an absolute path");
  if (WHOLE_TREE.includes(target)) violations.push("a whole-tree spelling");
  if (!STAGED_PATH.test(target)) violations.push("not one plain repository path");
  if (canonical !== target) violations.push(`a non-canonical path (${canonical})`);
  if (target.split("/").includes("..")) violations.push("a traversal path");
  if (SECRET_PATH.some((pattern) => pattern.test(canonical))) violations.push("a secret file");
  const forbidden = loadForbiddenPaths().find((glob) => pathGlobMatches(glob, canonical));
  if (forbidden !== undefined) violations.push(`a forbidden path (${forbidden})`);
  const kind = probe(canonical);
  if (OPTIONAL_LIFECYCLE_FILES.has(canonical)) {
    if (kind === "directory") violations.push("a directory, not an absent lifecycle file");
    else if (kind === "other") violations.push("not one regular file in the worktree");
  } else if (kind !== "file") {
    violations.push("not one regular file in the worktree");
  }
  return violations;
}

// The make grants are exact command text, and a text pattern cannot bind the working directory: the
// policy assumes the session runs at the repository root, where the reviewed Makefile lives (review
// round 5). The guard half of that assumption is that no nested Makefile exists in the source tree for
// a stray subdirectory invocation to pick up instead. Ignored build and vendor trees are skipped
// (`.gitignore` covers `tmp/`, `target/`, `node_modules/` and `dist/`, and the toolchain caches under
// `tmp/` hold vendored Makefiles that no grant can reach from a source directory).
const MAKEFILE_NAMES = new Set<string>(["GNUmakefile", "makefile", "Makefile"]);
const MAKEFILE_SCAN_IGNORED = new Set<string>([
  ".git",
  ".h2a",
  ".opendb-git",
  ".playwright-mcp",
  ".superpowers",
  ".worktrees",
  "dist",
  "node_modules",
  "target",
  "tmp"
]);

function findSourceMakefiles(directory: string, relative: string, found: string[]): void {
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const childRelative = relative === "" ? entry.name : `${relative}/${entry.name}`;
    if (entry.isDirectory()) {
      if (!MAKEFILE_SCAN_IGNORED.has(entry.name)) {
        findSourceMakefiles(`${directory}/${entry.name}`, childRelative, found);
      }
    } else if ((entry.isFile() || entry.isSymbolicLink()) && MAKEFILE_NAMES.has(entry.name)) {
      found.push(childRelative);
    }
  }
}

function sourceMakefiles(): string[] {
  const found: string[] = [];
  findSourceMakefiles(REPO_ROOT, "", found);
  return found.sort();
}

// One predicate for both the real allow list and the hypothetical entries: an entry is acceptable only when
// it matches a documented shape, does not reopen a closed hole, and stages exactly one allowed file.
function entryViolations(entry: string): string[] {
  const violations = FORBIDDEN_ALLOW.filter(([pattern]) => pattern.test(entry)).map(([, reason]) => reason);
  if (!BARE_TOOLS.has(entry) && !ALLOW_SHAPES.some(([pattern]) => pattern.test(entry))) {
    violations.push("matches no documented allow shape");
  }
  const target = GIT_ADD.exec(entry)?.[1];
  if (target !== undefined) violations.push(...stagingViolations(target));
  return violations;
}

// Claude Code matches a `Bash` rule against the whole command text, `*` standing for any text including
// spaces. A rule with no `*` matches one exact command, and a trailing `*` preceded by a space also matches
// the bare command. These helpers replay that match so a probe is judged the way the harness judges it.
function bashGlobToSource(glob: string): string {
  let source = "";
  for (const char of glob) {
    if (char === "*") source += ".*";
    else if (char === "?") source += ".";
    else source += escapeRegExp(char);
  }
  return source;
}

function bashRuleSource(rule: string): string {
  const body = rule.slice("Bash(".length, rule.lastIndexOf(")"));
  if (!body.includes("*")) return `^${bashGlobToSource(body)}$`;
  const bare = /^[^*]* \*$/.test(body) ? `|^${bashGlobToSource(body.slice(0, -2))}$` : "";
  return `^${bashGlobToSource(body)}$${bare}`;
}

function bashRuleMatches(rule: string, command: string): boolean {
  if (!rule.startsWith("Bash(")) return false;
  return new RegExp(bashRuleSource(rule)).test(command);
}

// Before matching, Claude Code strips a fixed set of wrappers. The repository rules mandate
// `nice -n 19 make ...`, so an exact `Bash(make lint)` has to match the wrapped spelling: the replay drops
// `nice`, `time`, `timeout`, `nohup`, `stdbuf`, `command`, `builtin` and `noglob` plus the wrapper's own
// flags and durations. The query form `command -v` is not modelled; no probe uses it.
const WRAPPERS = new Set(["nice", "time", "timeout", "nohup", "stdbuf", "command", "builtin", "noglob"]);

function stripWrapper(unit: string): string {
  const tokens = unit.split(/\s+/).filter((token) => token.length > 0);
  const head = tokens[0];
  if (head === undefined || tokens.length < 2 || !WRAPPERS.has(head)) return unit;
  let next = 1;
  while (next < tokens.length - 1) {
    const candidate = tokens[next] as string;
    if (!/^-\S+$/.test(candidate) && !/^\d+$/.test(candidate)) break;
    next += 1;
  }
  return tokens.slice(next).join(" ");
}

// Claude Code is aware of shell operators and splits a compound command before matching, on every
// subcommand and in both directions. A separator inside a quoted argument is text, not an operator: review
// round 3 replaced the bare regex split, which cut `make commit MSG="fix: a; b"` in two.
const SEPARATORS = new Set([";", "|", "&", "\n"]);

function splitCommands(command: string): string[] {
  const parts: string[] = [];
  let current = "";
  let quote: string | null = null;
  for (let index = 0; index < command.length; index += 1) {
    const char = command[index] as string;
    if (quote === "'") {
      current += char;
      if (char === "'") quote = null;
      continue;
    }
    if (quote === '"') {
      current += char;
      if (char === "\\" && index + 1 < command.length) {
        index += 1;
        current += command[index];
      } else if (char === '"') {
        quote = null;
      }
      continue;
    }
    if (char === "\\" && index + 1 < command.length) {
      index += 1;
      current += char + command[index];
      continue;
    }
    if (char === '"' || char === "'") {
      quote = char;
      current += char;
      continue;
    }
    if (SEPARATORS.has(char)) {
      parts.push(current);
      current = "";
      continue;
    }
    current += char;
  }
  parts.push(current);
  return parts.map((part) => part.trim()).filter((part) => part.length > 0);
}

// A command substitution or a backtick runs a command of its own, and the reference applies deny and ask
// rules to the nested text. This extractor reports one level; `units` below expands further levels so a
// deny or ask match is still found at any depth, while `allowed` and `runsWithoutPrompt` reject nesting
// deeper than one level outright (review round 5): a command the replay cannot judge at a glance never
// counts as runnable without a prompt. The scan honours quoting context (review round 4): inside single
// quotes `$(...)` and backticks are literal text, so a commit message such as
// `MSG='fix: $(git clean -fdx)'` carries no nested command, while the same text unquoted or in double
// quotes does execute and is reported. A backslash-escaped `$` or backtick is literal in both contexts,
// and `$((...))` is arithmetic expansion, not a command.
function nestedCommands(command: string): string[] {
  const nested: string[] = [];
  let quote: string | null = null;
  for (let index = 0; index < command.length; index += 1) {
    const char = command[index] as string;
    if (quote === "'") {
      if (char === "'") quote = null;
      continue;
    }
    if (quote === '"') {
      if (char === "\\" && index + 1 < command.length) {
        index += 1;
        continue;
      }
      if (char === '"') {
        quote = null;
        continue;
      }
    } else {
      if (char === "\\" && index + 1 < command.length) {
        index += 1;
        continue;
      }
      if (char === "'" || char === '"') {
        quote = char;
        continue;
      }
    }
    if (char === "$" && command[index + 1] === "(") {
      if (command[index + 2] === "(") {
        const close = command.indexOf("))", index + 3);
        index = close === -1 ? command.length : close + 1;
        continue;
      }
      const extracted = extractParenSubstitution(command, index + 2);
      if (extracted !== null) {
        const inner = extracted.text.trim();
        if (inner.length > 0) nested.push(inner);
        index = extracted.end;
      }
      continue;
    }
    if (char === "`") {
      const extracted = extractBacktickSubstitution(command, index + 1);
      if (extracted !== null) {
        const inner = extracted.text.trim();
        if (inner.length > 0) nested.push(inner);
        index = extracted.end;
      }
    }
  }
  return nested;
}

function extractParenSubstitution(command: string, start: number): { text: string; end: number } | null {
  let depth = 1;
  let quote: string | null = null;
  for (let index = start; index < command.length; index += 1) {
    const char = command[index] as string;
    if (quote === "'") {
      if (char === "'") quote = null;
      continue;
    }
    if (quote === '"') {
      if (char === "\\") index += 1;
      else if (char === '"') quote = null;
      continue;
    }
    if (char === "\\") {
      index += 1;
      continue;
    }
    if (char === "'" || char === '"') {
      quote = char;
      continue;
    }
    if (char === "(") depth += 1;
    else if (char === ")") {
      depth -= 1;
      if (depth === 0) return { text: command.slice(start, index), end: index };
    }
  }
  return null;
}

function extractBacktickSubstitution(command: string, start: number): { text: string; end: number } | null {
  for (let index = start; index < command.length; index += 1) {
    const char = command[index] as string;
    if (char === "\\") {
      index += 1;
      continue;
    }
    if (char === "`") return { text: command.slice(start, index), end: index };
  }
  return null;
}

// Substitution depth of one text: 0 with no executable substitution, otherwise one plus the deepest
// nested text it extracts. Each nested text is strictly shorter than its parent, so the recursion ends.
function nestedDepth(text: string): number {
  const nested = nestedCommands(text);
  if (nested.length === 0) return 0;
  return 1 + Math.max(...nested.map((inner) => nestedDepth(inner)));
}

function substitutionDepth(command: string): number {
  return Math.max(0, ...splitCommands(command).map((part) => nestedDepth(part)));
}

// Every unit the shell would run: the split subcommands plus their substitutions expanded level by
// level. Deny and ask detection uses this full expansion, so a forbidden command stops being invisible
// merely by sitting two substitutions deep.
function units(command: string): string[] {
  const expanded = [...splitCommands(command)];
  for (let index = 0; index < expanded.length; index += 1) {
    expanded.push(...nestedCommands(expanded[index] as string));
  }
  return expanded;
}

function denied(rules: string[], command: string): boolean {
  return units(command).some((part) => rules.some((rule) => bashRuleMatches(rule, stripWrapper(part))));
}

function allowed(rules: string[], command: string): boolean {
  if (substitutionDepth(command) > 1) return false;
  return units(command).every((part) => rules.some((rule) => bashRuleMatches(rule, stripWrapper(part))));
}

function asked(rules: string[], command: string): boolean {
  return units(command).some((part) => rules.some((rule) => bashRuleMatches(rule, stripWrapper(part))));
}

// Claude Code runs a built-in set of read-only commands without a prompt in every mode, and the set is
// not configurable: `ls`, `cat`, `echo`, `pwd`, `head`, `tail`, `grep`, `find`, `wc`, `which`, `diff`,
// `stat`, `du`, `cd` and read-only forms of git. The reference names the git forms only by family, so
// the installed engine (2.1.346, its subcommand alternation read from the binary) pins the list modelled
// here: blame, cat-file, check-attr, check-ignore, diff and its hyphenated siblings, grep, log,
// ls-files, rev-list, show and status, plus rev-parse. `branch`, `remote` and `stash` count only in
// their read-only shapes, and a `find` with a write action prompts in the engine, so it stays out.
const BUILTIN_COMMANDS = new Set<string>([
  "ls",
  "cat",
  "echo",
  "pwd",
  "head",
  "tail",
  "grep",
  "find",
  "wc",
  "which",
  "diff",
  "stat",
  "du",
  "cd"
]);
const BUILTIN_GIT_READS = new Set<string>([
  "blame",
  "cat-file",
  "check-attr",
  "check-ignore",
  "diff",
  "diff-files",
  "diff-index",
  "diff-tree",
  "grep",
  "log",
  "ls-files",
  "rev-list",
  "show",
  "status",
  "rev-parse"
]);
const FIND_WRITE_ACTIONS = new Set<string>(["-exec", "-execdir", "-delete", "-fprint", "-fprint0", "-fprintf", "-fls"]);
const BRANCH_WRITE_FLAGS = new Set<string>(["-d", "-D", "-m", "-M", "-c", "-C", "--delete", "--move", "--copy"]);

function isBuiltinReadOnly(unit: string): boolean {
  const tokens = stripWrapper(unit).split(/\s+/).filter((token) => token.length > 0);
  const head = tokens[0];
  if (head === undefined) return false;
  if (head === "find") return !tokens.some((token) => FIND_WRITE_ACTIONS.has(token));
  if (BUILTIN_COMMANDS.has(head)) return true;
  if (head !== "git") return false;
  const subcommand = tokens[1];
  if (subcommand === undefined || subcommand.startsWith("-")) return false;
  if (subcommand === "branch") return !tokens.some((token) => BRANCH_WRITE_FLAGS.has(token));
  if (subcommand === "remote") {
    const next = tokens[2];
    return next === undefined || next.startsWith("-");
  }
  if (subcommand === "stash") return tokens[2] === "show" || tokens[2] === "list";
  return BUILTIN_GIT_READS.has(subcommand);
}

// The effective Manual-mode outcome of the real engine, in its documented order: a deny match on any
// subcommand refuses, an ask match on any subcommand prompts, and only then may every subcommand run
// by matching an allow rule or by being in the built-in read-only set. A command that reaches none of
// these prompts by default, which is the `false` case here.
function runsWithoutPrompt(allowRules: string[], askRules: string[], denyRules: string[], command: string): boolean {
  if (denied(denyRules, command) || asked(askRules, command)) return false;
  if (substitutionDepth(command) > 1) return false;
  return units(command).every((part) => {
    const unit = stripWrapper(part);
    return allowRules.some((rule) => bashRuleMatches(rule, unit)) || isBuiltinReadOnly(unit);
  });
}

// A `Read` deny entry is a gitignore path pattern: `//` anchors at the filesystem root, `~/` at the home
// directory, `/` at the settings source and a bare path at the current directory, while a pattern with no
// slash matches a file name at any depth.
function readRuleMatches(rule: string, filePath: string): boolean {
  if (!rule.startsWith("Read(")) return false;
  const body = rule.slice("Read(".length, rule.lastIndexOf(")"));
  const anchored = readAnchor(body);
  const glob = anchored.relative.includes("/") ? anchored.relative : `**/${anchored.relative}`;
  const prefix = anchored.base === "" ? "/" : `${escapeRegExp(anchored.base)}/`;
  return new RegExp(`^${prefix}${pathGlobToSource(glob)}$`).test(filePath);
}

function readAnchor(body: string): { base: string; relative: string } {
  if (body.startsWith("//")) return { base: "", relative: body.slice(2) };
  if (body.startsWith("~/")) return { base: HOME_DIR, relative: body.slice(2) };
  if (body.startsWith("/")) return { base: REPO_ROOT, relative: body.slice(1) };
  return { base: REPO_ROOT, relative: body.startsWith("./") ? body.slice(2) : body };
}

describe("permission matcher (documented Claude Code semantics)", () => {
  it("matches a trailing wildcard on the bare command, and only across one segment", () => {
    expect(bashRuleMatches("Bash(ls *)", "ls")).toBe(true);
    expect(bashRuleMatches("Bash(ls *)", "ls -la")).toBe(true);
    expect(bashRuleMatches("Bash(ls *)", "lsof")).toBe(false);
    expect(bashRuleMatches("Bash(ls*)", "lsof")).toBe(true);
    expect(bashRuleMatches("Bash(git status *)", "git status")).toBe(true);
  });

  it("requires the text before a non-trailing wildcard", () => {
    expect(bashRuleMatches("Bash(npm run build)", "npm run build")).toBe(true);
    expect(bashRuleMatches("Bash(npm run build)", "npm run build --watch")).toBe(false);
    expect(bashRuleMatches("Bash(git log * main)", "git log --oneline main")).toBe(true);
    expect(bashRuleMatches("Bash(git log * main)", "git log main")).toBe(false);
    expect(bashRuleMatches("Bash(* --help *)", "npm --help x")).toBe(true);
    expect(bashRuleMatches("Bash(* --help *)", "npm --help")).toBe(false);
  });

  it("matches every subcommand of a compound command", () => {
    expect(allowed(["Bash(git status)", "Bash(make test)"], "git status && make test")).toBe(true);
    expect(allowed(["Bash(git status)"], "git status && make test")).toBe(false);
    expect(denied(["Bash(rm -rf /)"], "git status && rm -rf /")).toBe(true);
  });

  it("keeps a separator inside a quoted argument as text", () => {
    // The round-three finding: the bare regex split cut a legitimately quoted message into a second
    // command, so `make commit MSG="fix: a; b"` was judged as `make commit MSG="fix: a` plus `b"`.
    expect(splitCommands('make commit MSG="fix: a; b"')).toEqual(['make commit MSG="fix: a; b"']);
    expect(splitCommands("make commit MSG='fix: a | b'")).toEqual(["make commit MSG='fix: a | b'"]);
    expect(splitCommands('make commit MSG="fix: a -f b" && git status')).toEqual([
      'make commit MSG="fix: a -f b"',
      "git status"
    ]);
    expect(splitCommands('echo "a \\" ; b"')).toEqual(['echo "a \\" ; b"']);
    expect(splitCommands('git status && git log --oneline')).toEqual(["git status", "git log --oneline"]);
    expect(splitCommands("git status;git diff\nmake test")).toEqual(["git status", "git diff", "make test"]);
  });

  it("reads the same quoted command the same way on the deny side", () => {
    expect(denied([...SECRET_DENY], 'make commit MSG="fix: git log -p inside a message"')).toBe(false);
    expect(denied([...SECRET_DENY], "git status; git log -p")).toBe(true);
    expect(denied(["Bash(git clean *-f*)"], 'echo "$(git clean -fdx)"')).toBe(true);
    expect(allowed(["Bash(make lint)"], 'make lint "$(git clean -fdx)"')).toBe(false);
  });

  it("reads a substitution only where the shell would run it", () => {
    // Review round 4: the scanner ignored quoting context, so literal text in a single-quoted commit
    // message was misread as a nested command. Single quotes make `$(...)` and backticks literal;
    // double quotes and no quotes let them run; a backslash makes them literal again.
    expect(nestedCommands("make commit MSG='fix: $(git clean -fdx)'")).toEqual([]);
    expect(nestedCommands("echo '`git clean -fdx`'")).toEqual([]);
    expect(nestedCommands('echo "$(git clean -fdx)"')).toEqual(["git clean -fdx"]);
    expect(nestedCommands("echo $(git clean -fdx)")).toEqual(["git clean -fdx"]);
    expect(nestedCommands("echo `git clean -fdx`")).toEqual(["git clean -fdx"]);
    expect(nestedCommands('echo "\\$(git clean -fdx)"')).toEqual([]);
    expect(nestedCommands("echo \\$(git clean -fdx)")).toEqual([]);
    expect(nestedCommands("echo $((1 + 2))")).toEqual([]);
    expect(denied(["Bash(git clean *-f*)"], "make commit MSG='fix: $(git clean -fdx)'")).toBe(false);
    expect(denied(["Bash(git clean *-f*)"], 'make commit MSG="fix: $(git clean -fdx)"')).toBe(true);
  });

  it("rejects substitution nesting deeper than one level", () => {
    // Review round 5: one-level expansion hid a forbidden command two substitutions deep, behind an
    // outer `echo` the built-in set runs without asking. Deny and ask detection now expands every
    // level, and depth above one is rejected as allowed text even when every command inside is benign.
    expect(substitutionDepth("git status")).toBe(0);
    expect(substitutionDepth("echo $(git status)")).toBe(1);
    expect(substitutionDepth("echo $(echo $(git status))")).toBe(2);
    expect(nestedCommands("echo $(echo $(git clean -fdx))")).toEqual(["echo $(git clean -fdx)"]);
    expect(denied(["Bash(git clean *-f*)"], "echo $(echo $(git clean -fdx))")).toBe(true);
    expect(asked(["Bash(git log *)"], "echo $(echo $(git log --oneline))")).toBe(true);
    expect(allowed(["Bash(echo *)", "Bash(git status)"], "echo $(git status)")).toBe(true);
    expect(allowed(["Bash(echo *)", "Bash(git status)"], "echo $(echo $(git status))")).toBe(false);
  });

  it("strips a wrapper before matching", () => {
    // `rules/MASTER.md` mandates `nice -n 19 make ...`, and the reference strips `nice`, its flags and its
    // duration before an allow rule is matched.
    expect(stripWrapper("nice -n 19 make lint")).toBe("make lint");
    expect(stripWrapper("timeout 30 make test")).toBe("make test");
    expect(stripWrapper("make -f /tmp/evil.mk test")).toBe("make -f /tmp/evil.mk test");
  });

  it("anchors a Read rule on its own path type", () => {
    expect(readRuleMatches("Read(./.env)", `${REPO_ROOT}/.env`)).toBe(true);
    expect(readRuleMatches("Read(.env)", `${REPO_ROOT}/.env`)).toBe(true);
    expect(readRuleMatches("Read(.env)", `${REPO_ROOT}/nested/.env`)).toBe(true);
    expect(readRuleMatches("Read(**/.env)", `${REPO_ROOT}/nested/.env`)).toBe(true);
    expect(readRuleMatches("Read(**/.env)", `${REPO_ROOT}/.env`)).toBe(true);
    expect(readRuleMatches("Read(//**/.env)", "/srv/app/.env")).toBe(true);
    expect(readRuleMatches("Read(~/**/.env)", `${HOME_DIR}/app/.env`)).toBe(true);
    expect(readRuleMatches("Read(~/**/.env)", "/srv/app/.env")).toBe(false);
  });

  it("keeps a relative Read rule inside the working directory", () => {
    // The round-two gap: a relative rule cannot see a secret outside the checkout.
    expect(readRuleMatches("Read(**/.env*)", "/srv/app/.env")).toBe(false);
    expect(readRuleMatches("Read(**/.env*)", `${REPO_ROOT}/.env.local`)).toBe(true);
    expect(readRuleMatches("Read(//**/.env*)", "/srv/app/.env")).toBe(true);
    expect(readRuleMatches("Read(//**/.env*)", `${HOME_DIR}/app/.env.local`)).toBe(true);
    expect(readRuleMatches("Read(//**/*.env)", "/srv/app/prod.env")).toBe(true);
    expect(readRuleMatches("Read(~/**/*.env)", `${HOME_DIR}/app/prod.env`)).toBe(true);
  });

  it("covers every Read deny entry with a probe path", () => {
    const probes = [
      `${REPO_ROOT}/.env`,
      `${REPO_ROOT}/.env.local`,
      `${REPO_ROOT}/nested/.env`,
      `${REPO_ROOT}/prod.env`,
      "/srv/app/.env",
      "/srv/app/prod.env",
      `${HOME_DIR}/app/.env`,
      `${HOME_DIR}/app/prod.env`
    ];
    const uncovered = READ_DENY.filter((rule) => !probes.some((path) => readRuleMatches(rule, path)));
    expect(uncovered).toEqual([]);
  });
});

describe("agent permission policy", () => {
  const { allow, deny, ask } = loadSettings().permissions;

  it("guards every deny entry, and keeps every guarded entry in the file", () => {
    const unguarded = deny.filter((entry) => !GUARDED_DENY.includes(entry));
    const missing = GUARDED_DENY.filter((entry) => !deny.includes(entry));
    expect(unguarded).toEqual([]);
    expect(missing).toEqual([]);
  });

  it("guards every ask entry, and keeps every guarded entry in the file", () => {
    const unguarded = ask.filter((entry) => !GUARDED_ASK.includes(entry));
    const missing = GUARDED_ASK.filter((entry) => !ask.includes(entry));
    expect(unguarded).toEqual([]);
    expect(missing).toEqual([]);
    expect(ask.filter((entry) => allow.includes(entry) || deny.includes(entry))).toEqual([]);
  });

  it("prompts for the sensitive reads the built-in set would run without asking", () => {
    // The built-in read-only set is not configurable, so absence from the allow list never prompted
    // for these forms in the real engine (review round 4). Each probe is a built-in read-only git
    // form, so only the ask (or deny) entry stands between it and a silent run; `gh pr diff` is
    // outside the built-in set and is asked explicitly as the patch-printing GitHub read.
    const gitProbes = [
      "git diff",
      "git diff --stat",
      "git diff --cached",
      "git diff HEAD",
      "git diff main...HEAD",
      "git diff HEAD~1 HEAD",
      "git diff-tree -r HEAD~1 HEAD",
      "git show HEAD",
      "git show --stat HEAD",
      "git log",
      "git log --oneline -5",
      "git log -1p",
      "git blame README.md",
      "git grep secret",
      "git cat-file -p HEAD:README.md",
      "git stash show",
      "git stash show -p",
      "git status -v",
      "git status --verbose"
    ];
    expect(gitProbes.filter((command) => !isBuiltinReadOnly(command))).toEqual([]);
    expect(gitProbes.filter((command) => runsWithoutPrompt(allow, ask, deny, command))).toEqual([]);
    expect(asked(ask, "gh pr diff 42")).toBe(true);
    expect(runsWithoutPrompt(allow, ask, deny, "gh pr diff 42")).toBe(false);
  });

  it("prompts for recursive content searches that never name a secret file", () => {
    // Review round 5: `grep -rn x .` reaches a `.env` in the tree it walks without naming it, and
    // `grep` is in the built-in read-only set, so only the ask entries stop a silent run. `rg` and
    // `rgrep` are recursive by default.
    expect(RECURSIVE_SEARCH_PROBES.filter((command) => !asked(ask, command))).toEqual([]);
    expect(RECURSIVE_SEARCH_PROBES.filter((command) => runsWithoutPrompt(allow, ask, deny, command))).toEqual([]);
    expect(RECURSIVE_SEARCH_PROBES.filter((command) => denied(deny, command))).toEqual([]);
  });

  it("finds exactly one source Makefile, at the repository root the make grants assume", () => {
    // A text pattern cannot bind the working directory, so the grants assume the session runs at the
    // root (see the docs). This is the guard half: a nested source Makefile would let the same exact
    // `make <target>` text run that file's recipes from a subdirectory instead.
    expect(sourceMakefiles()).toEqual(["Makefile"]);
  });

  it("asks for nothing the documented workflow needs", () => {
    expect(MUST_RUN.filter((command) => asked(ask, command))).toEqual([]);
  });

  it("denies every probed destructive spelling", () => {
    expect(MUST_DENY.filter((command) => !denied(deny, command))).toEqual([]);
  });

  it("leaves the branch workflow and safe inspection out of the deny list", () => {
    const blocked = MUST_PROMPT.flatMap((command) => {
      const denier = deny.find((rule) => units(command).some((part) => bashRuleMatches(rule, stripWrapper(part))));
      return denier === undefined ? [] : [`${command} <- ${denier}`];
    });
    expect(blocked).toEqual([]);
  });

  it("runs the documented workflow without a prompt", () => {
    expect(MUST_RUN.filter((command) => !allowed(allow, command))).toEqual([]);
  });

  it("denies nothing the documented workflow needs", () => {
    expect(MUST_RUN.filter((command) => denied(deny, command))).toEqual([]);
  });

  it("reaches no goal, option or pathspec the policy never grants", () => {
    // Judged by the effective outcome, not the allow list alone: a read-only git probe that no allow
    // entry reaches would still run silently through the built-in set unless an ask entry prompts.
    expect(MUST_NOT_RUN.filter((command) => runsWithoutPrompt(allow, ask, deny, command))).toEqual([]);
  });

  it("grants exact command text only, with no wildcard and no variable", () => {
    // The round-three convergence: a `*` stands for any text including spaces, so no spelling of the deny
    // list can keep an option away from a grant that ends in one. Every entry is therefore exact text.
    expect(allow.filter((entry) => entry.startsWith("Bash(") && /[*?]/.test(entry))).toEqual([]);
    expect(allow.filter((entry) => entry.startsWith("Bash(") && entry.includes("="))).toEqual([]);
  });

  it("reaches no option, revision or extra file through any allow entry", () => {
    // Every Bash entry is one exact command, so appending anything is a different command. This sweep is the
    // proof: no entry reaches a widening suffix, the two removed variable grants included.
    const probes = allow
      .filter((entry) => entry.startsWith("Bash("))
      .flatMap((entry) => {
        const body = entry.slice("Bash(".length, -1);
        return WIDENING_SUFFIXES.map((suffix) => `${body}${suffix}`);
      });
    expect(probes.filter((command) => allowed(allow, command))).toEqual([]);
  });

  it("prompts for a make invocation that carries a variable", () => {
    const probes = [
      'make commit MSG="fix: x"',
      'make commit MSG="fix: guard the -f and -C spellings"',
      'make commit MSG="fix: a ; b"',
      'make commit MSG="fix: x" -f /tmp/evil.mk',
      "make vitest MAXWORKERS=2",
      "make vitest MAXWORKERS=2 -k",
      "make vitest MAXWORKERS=2 -f /tmp/evil.mk"
    ];
    expect(probes.filter((command) => allowed(allow, command))).toEqual([]);
    expect(probes.filter((command) => denied(deny, command))).toEqual([]);
    expect(allow.filter((entry) => entry.startsWith("Bash(make ") && entry.includes("="))).toEqual([]);
  });

  it("grants no command that renders the content of a commit", () => {
    const probes = [
      "git show HEAD",
      "git show --stat HEAD",
      "git show HEAD:.env",
      "git log",
      "git log -p",
      "git log -1p",
      "git log --oneline -5",
      "git diff",
      "git diff --cached",
      "git diff HEAD~1 HEAD",
      "git diff main...HEAD",
      "git status -v",
      "git blame README.md",
      "git cat-file -p HEAD:README.md"
    ];
    expect(probes.filter((command) => runsWithoutPrompt(allow, ask, deny, command))).toEqual([]);
    expect(allow.filter((entry) => /^Bash\(git (show|log|diff|blame|grep|cat-file|stash)\b/.test(entry))).toEqual([]);
  });

  it("reaches no make option through its exact target grants", () => {
    const probes = [...MAKE_OPTION_DENY_PROBES, ...MAKE_APPENDED_PROBES];
    expect(probes.filter((command) => allowed(allow, command))).toEqual([]);
  });

  it("denies the make options that select another makefile, directory or failure policy", () => {
    expect(MAKE_OPTION_DENY_PROBES.filter((command) => !denied(deny, command))).toEqual([]);
  });

  it("does not read a make option out of a commit message", () => {
    // `Bash(make *-f *)` refused `make commit MSG="… -f …"`, a documented workflow step, so every make
    // option pattern anchors at the first argument and the message stays out of the deny list.
    expect(MAKE_APPENDED_PROBES.filter((command) => denied(deny, command))).toEqual([]);
    expect(denied(deny, 'make commit MSG="fix: guard the -f and -C spellings"')).toBe(false);
    expect(denied(deny, 'make commit MSG="fix: keep a -u and a -p in a message"')).toBe(false);
  });

  it("allows only entries that match a documented shape", () => {
    const violations = allow.flatMap((entry) => entryViolations(entry).map((reason) => `${entry} -> ${reason}`));
    expect(violations).toEqual([]);
  });

  it("refuses broader entries a later edit could add", () => {
    expect(BROADER_ENTRIES.filter((entry) => entryViolations(entry).length === 0)).toEqual([]);
  });

  it("stages named files only, never a directory or the whole tree", () => {
    const staging = allow.flatMap((entry) => {
      const target = GIT_ADD.exec(entry)?.[1];
      return target === undefined ? [] : [target];
    });
    expect(staging.length).toBe(GIT_ADD_GRANTS.length);
    expect(staging.filter((target) => stagingViolations(target).length > 0)).toEqual([]);
    expect(staging.filter((target) => !STAGED_PATH.test(target) || WHOLE_TREE.includes(target))).toEqual([]);
  });

  it("keeps the BRANCH.md grant valid after the file is removed before merge", () => {
    // `BRANCH.md` is deleted in the last commit on every branch, so the merged tree has the grant
    // without the file. The probe stands in for that tree: the lifecycle file passes with no file
    // behind it, an ordinary file does not. Review round 5: the waiver is absence only, so a
    // directory (or any other present non-file) at that path fails instead of passing.
    expect(stagingViolations("BRANCH.md", () => "absent")).toEqual([]);
    expect(stagingViolations("BRANCH.md", () => "file")).toEqual([]);
    expect(stagingViolations("BRANCH.md", () => "directory")).toContain(
      "a directory, not an absent lifecycle file"
    );
    expect(stagingViolations("BRANCH.md", () => "other")).toContain("not one regular file in the worktree");
    expect(stagingViolations("README.md", () => "absent")).toContain("not one regular file in the worktree");
    expect(stagingViolations("README.md", () => "directory")).toContain("not one regular file in the worktree");
    expect(entryViolations("Bash(git add BRANCH.md)")).toEqual([]);
    expect(allow).toContain("Bash(git add BRANCH.md)");
  });

  it("keeps the documented workflow runnable", () => {
    // Make-only is the single entry point; git reads, GitHub reads and Track reads carry the branch discipline.
    for (const entry of [
      ...MAKE_TARGETS.map((target) => `Bash(make ${target})`),
      ...GIT_READS.map((command) => `Bash(${command})`),
      ...GITHUB_READS.map((command) => `Bash(${command})`),
      ...TRACK_READS.map((command) => `Bash(${command})`),
      ...GIT_ADD_GRANTS.map((path) => `Bash(git add ${path})`),
      "Agent"
    ]) {
      expect(allow).toContain(entry);
      expect(entryViolations(entry)).toEqual([]);
    }
  });

  it("states the allow, ask and deny counts it ships", () => {
    const docs = readFileSync(DOCS, "utf8");
    expect(docs).toContain(`## The allow model (${allow.length} entries)`);
    expect(docs).toContain(`## The ask list (${ask.length} entries)`);
    expect(docs).toContain(`## The deny list (${deny.length} entries)`);
  });

  it("grants no background Monitor: its argument bypasses every Bash pattern", () => {
    expect(allow).not.toContain("Monitor");
  });

  it("keeps one grant per entry and no entry in both lists", () => {
    expect(new Set(allow).size).toBe(allow.length);
    expect(new Set(deny).size).toBe(deny.length);
    expect(new Set(ask).size).toBe(ask.length);
    expect(deny.filter((entry) => allow.includes(entry))).toEqual([]);
    expect(ask.filter((entry) => allow.includes(entry) || deny.includes(entry))).toEqual([]);
  });

  it("grants no Playwright browser tool, which no current workflow step uses", () => {
    expect(allow.filter((entry) => entry.startsWith("mcp__playwright__"))).toEqual([]);
  });
});
