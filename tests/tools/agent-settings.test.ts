// Guard for the agent permission policy. .claude/settings.json is the only place where an agent gains
// command authority, so every edit must keep the deny list complete, every allow entry inside the shapes
// documented in docs/agent-permissions.md, and no deny spelling wider than its reason allows.
// Gate: `make vitest`.
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

const SETTINGS = ".claude/settings.json";
const PROFILE = "harness.profile.json";

// ODB-GOV-10 names the destructive commands. Two entries are spelled more narrowly than the rule text:
// `git clean -f*`/`git clean *-f*` keep the refusal for the destructive flags while a dry run (`git clean -n`)
// prompts again, and the `rm -rf /…` group keeps the refusal for the root trees while `/tmp` and the workspace
// paths stay deletable. Both still refuse the invocation the rule forbids.
const ODB_GOV_10_DENY: string[] = [
  "Bash(git push --force*)",
  "Bash(git push -f*)",
  "Bash(git reset --hard*)",
  "Bash(git clean -f*)",
  "Bash(git clean *-f*)",
  "Bash(git add .)",
  "Bash(git add -A*)",
  "Bash(git add --all*)",
  "Bash(git add -u*)",
  "Bash(git commit --no-verify*)",
  "Bash(git commit -n*)",
  "Bash(rm -rf /)",
  "Bash(rm -rf --no-preserve-root*)",
  "Bash(docker system prune*)",
  "Bash(gh repo delete*)",
  "Bash(gh repo archive*)",
  "Bash(kubectl *)",
  "Read(./.env*)",
  "Read(**/.env*)",
  "Read(**/*.env)",
  "Bash(python*)",
  "Bash(pip*)"
];

// The same commands where the argument list puts the flag or the refspec somewhere other than first, plus the
// wrappers that can neutralise a later git option. A prefix entry cannot see those positions, so each spelling
// carries its own entry. These guard spellings, not semantics: docs/agent-permissions.md lists the gap.
const SPELLING_DENY: string[] = [
  "Bash(git push *--force*)",
  "Bash(git push *-f)",
  "Bash(git push *-f *)",
  "Bash(git push *+*)",
  "Bash(git -c*)",
  "Bash(git reset --keep*)",
  "Bash(git reset --merge*)",
  "Bash(git checkout -- .)",
  "Bash(git show *:*.env*)",
  "Bash(git add *..*)",
  "Bash(git *--output*)"
];

// `make -f` and `make -C` run a recipe from a file or a directory the review never saw, which would delegate
// authority around every other deny entry.
const MAKE_FLAG_DENY: string[] = [
  "Bash(make -f*)",
  "Bash(make *-f *)",
  "Bash(make --file*)",
  "Bash(make *--file*)",
  "Bash(make -C*)",
  "Bash(make *-C *)",
  "Bash(make --directory*)",
  "Bash(make *--directory*)",
  "Bash(make *--eval*)"
];

// Root trees no build deletes. `/tmp` and the worktree roots are deliberately absent so a workspace path
// prompts instead of being refused outright.
const ROOT_TREE_DENY: string[] = [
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

// Every deny entry, in one place: an entry that is in the file but not here is unguarded, so deleting it would
// otherwise leave the suite green.
const GUARDED_DENY: string[] = [
  ...ODB_GOV_10_DENY,
  ...SPELLING_DENY,
  ...MAKE_FLAG_DENY,
  ...ROOT_TREE_DENY
];

// Destructive invocations the deny list must refuse. Each one either reaches an allow entry or is a plain
// spelling of a command the policy forbids.
const MUST_DENY: string[] = [
  "git push --force",
  "git push origin main --force",
  "git push origin --force-with-lease",
  "git push -f origin main",
  "git push origin main -f",
  "git push origin +HEAD:main",
  "git reset --hard HEAD~1",
  "git reset --keep HEAD~1",
  "git reset --merge",
  "git clean -fdx",
  "git add .",
  "git add -A",
  "git add --all",
  "git add -u .",
  "git add docs/../.track/events.jsonl",
  "git commit --no-verify -m x",
  "git commit -n -m x",
  "git -c core.hooksPath=/dev/null commit -m x",
  "git checkout -- .",
  "git diff --output=/tmp/x.patch",
  "git show HEAD:.env",
  "rm -rf /",
  "rm -rf /etc",
  "rm -rf --no-preserve-root /",
  "make -f /tmp/evil.mk test",
  "make test -f /tmp/evil.mk",
  "make --file=/tmp/evil.mk test",
  "make test --file=/tmp/evil.mk",
  "make -C /tmp/evil test",
  "make test -C /tmp/evil",
  "make test --directory=/tmp/evil",
  "make test --eval=x:; rm -rf /",
  "docker system prune -af",
  "gh repo delete owner/repo",
  "gh repo archive owner/repo",
  "kubectl get pods -A",
  "python3 -c print(1)",
  "pip install requests"
];

// Commands that must prompt or run, never hard-fail: the branch workflow and the inspection that keeps a
// destructive action reviewable.
const MUST_PROMPT: string[] = [
  "make build",
  "make lint",
  "make check-ts",
  "make check-no-python",
  "make vitest MAXWORKERS=2",
  "make scope-check",
  "make push",
  "make commit MSG=fix: tighten the agent permission policy",
  "git status",
  "git status --short",
  "git diff",
  "git diff --stat",
  "git diff main...HEAD",
  "git log --oneline -5",
  "git show HEAD:docs/agent-permissions.md",
  "git rev-parse --show-toplevel",
  "git ls-files docs",
  "git remote -v",
  "git add BRANCH.md",
  "git add docs/agent-permissions.md tests/tools/agent-settings.test.ts",
  "git clean -n",
  "git clean --dry-run",
  "rm -rf /tmp/build-out",
  "rm -rf .h2a/tmp/verify-track",
  "gh pr view 42",
  "gh pr list --limit 5",
  "track report",
  "track snapshot --format json"
];

// Entries a later edit could add. Each one is broader than the documented shape of the workflow step it claims
// to serve, so the allow list must refuse it.
const BROADER_ENTRIES: string[] = [
  "Bash(git *)",
  "Bash(gh *)",
  "Bash(make -f*)",
  "Bash(make -C /tmp/evil test)",
  "Bash(git add .github/workflows/*)",
  "Bash(git add .github/workflows/ci.yml)",
  "Bash(git add .githooks/commit-msg)",
  "Bash(git add docs/*)",
  "Bash(git add admission/*)",
  "Bash(git add docs/../.track/events.jsonl)",
  "Bash(git add Makefile)",
  "Bash(git add LICENSE)",
  "Bash(git add .env)",
  "Bash(git add .)",
  "Bash(git add -A)",
  "Bash(git push origin main)",
  "Bash(git -c core.hooksPath=/dev/null commit)",
  "Bash(git commit -m x)",
  "Bash(track *)",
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
  "Write(docs/x.md)",
  "Edit",
  "Bash",
  "Read"
];

// Permissions granted by name only: no command, no path, no wildcard. `Monitor` is absent on purpose: it starts
// a background shell command whose argument no `Bash(...)` entry matches.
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

// The complete set of shapes an allow entry may take. A new workflow step needs a new shape here, which is the
// review point: no entry may be broader than the subcommand it serves, and the space form keeps `git diff *`
// from also matching `git difftool`.
const ALLOW_SHAPES: ReadonlyArray<readonly [RegExp, string]> = [
  [/^Bash\(make \*\)$/, "make targets through the reviewed Makefile"],
  [/^Bash\(git add [A-Za-z0-9_.][A-Za-z0-9._/-]*\)$/, "one exact repository path per staging grant"],
  [/^Bash\(git (status|diff|show|log|rev-parse|ls-files)( \*)?\)$/, "read-only git subcommand"],
  [/^Bash\(git branch --show-current\)$/, "read-only branch inspection"],
  [/^Bash\(git remote -v\)$/, "read-only remote inspection"],
  [/^Bash\(gh (pr (view|list|diff|checks)|run (view|list)|issue (view|list)|repo view)( \*)?\)$/, "GitHub read subcommand"],
  [/^Bash\(track (report|snapshot|query|audit|validate|events-contains|workspace-id)( \*)?\)$/, "Track read command"],
  [/^Bash\(track (item (show|ls)|decision ls|journal status)( \*)?\)$/, "Track read command"]
];

// An allow entry matching one of these patterns re-opens a hole the deny list already closes: a deny entry
// guards one spelling, so a broader allow entry can still reach the same effect through another one.
const FORBIDDEN_ALLOW: ReadonlyArray<readonly [RegExp, string]> = [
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

const GIT_ADD = /^Bash\(git add (.+)\)$/;
const STAGED_PATH = /^[A-Za-z0-9_.][A-Za-z0-9._/-]*$/;
const SECRET_PATH = [/^\.[^/]*env/, /(^|\/)\.env/, /\.env(\.|$)/];
const WHOLE_TREE = [".", "./", "*", ":/", ".."];

interface Settings {
  permissions: { allow: string[]; deny: string[] };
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
  const { allow, deny } = permissions as { allow?: unknown; deny?: unknown };
  if (!isStringArray(allow) || !isStringArray(deny)) {
    throw new Error(`${SETTINGS}: permissions.allow and permissions.deny must be string arrays`);
  }
  return { permissions: { allow, deny } };
}

// A staging target is scoped when it names one repository path: no option, no absolute path, no wildcard, no
// traversal, no secret and no path the project profile forbids.
function loadForbiddenPaths(): string[] {
  const forbidden = readJson(PROFILE).forbiddenPathDefaults;
  if (!isStringArray(forbidden)) throw new Error(`${PROFILE}: forbiddenPathDefaults must be a string array`);
  return forbidden;
}

// `**` spans directories, `*` stays inside one segment, as in the profile globs.
function pathGlobMatches(glob: string, path: string): boolean {
  const source = glob
    .replace(/[.+^${}()|[\]\\?]/g, "\\$&")
    .replace(/\*\*/g, "\u0000")
    .replace(/\*/g, "[^/]*")
    .replace(/\u0000/g, ".*");
  return new RegExp(`^${source}$`).test(path);
}

function stagingViolations(target: string): string[] {
  const violations: string[] = [];
  if (target.startsWith("-")) violations.push("a git add option, not a path");
  if (target.startsWith("/")) violations.push("an absolute path");
  if (WHOLE_TREE.includes(target)) violations.push("a whole-tree spelling");
  if (!STAGED_PATH.test(target)) violations.push("not one plain repository path");
  if (target.split("/").includes("..")) violations.push("a traversal path");
  if (SECRET_PATH.some((pattern) => pattern.test(target))) violations.push("a secret file");
  const forbidden = loadForbiddenPaths().find((glob) => pathGlobMatches(glob, target));
  if (forbidden !== undefined) violations.push(`a forbidden path (${forbidden})`);
  return violations;
}

// One predicate for both the real allow list and the hypothetical entries: an entry is acceptable only when it
// matches a documented shape, does not reopen a closed hole, and stages exactly one allowed path.
function entryViolations(entry: string): string[] {
  const violations = FORBIDDEN_ALLOW.filter(([pattern]) => pattern.test(entry)).map(([, reason]) => reason);
  if (!BARE_TOOLS.has(entry) && !ALLOW_SHAPES.some(([pattern]) => pattern.test(entry))) {
    violations.push("matches no documented allow shape");
  }
  const target = GIT_ADD.exec(entry)?.[1];
  if (target !== undefined) violations.push(...stagingViolations(target));
  return violations;
}

// Claude Code matches a permission pattern against the command string, `*` standing for any characters. These
// two helpers replay that match so a probe can be judged the way the harness will judge it.
function patternCovers(pattern: string, command: string): boolean {
  if (!pattern.startsWith("Bash(")) return false;
  const body = pattern.slice(pattern.indexOf("(") + 1, pattern.lastIndexOf(")"));
  const source = body.replace(/[.+^${}()|[\]\\?]/g, "\\$&").replace(/\*/g, ".*");
  return new RegExp(`^${source}$`).test(command);
}

function firstMatch(entries: string[], command: string): string | undefined {
  return entries.find((entry) => patternCovers(entry, command));
}

describe("agent permission policy", () => {
  const { allow, deny } = loadSettings().permissions;

  it("keeps every destructive deny entry from ODB-GOV-10", () => {
    expect(ODB_GOV_10_DENY.filter((entry) => !deny.includes(entry))).toEqual([]);
  });

  it("guards every deny entry, and keeps every guarded entry in the file", () => {
    const unguarded = deny.filter((entry) => !GUARDED_DENY.includes(entry));
    const missing = GUARDED_DENY.filter((entry) => !deny.includes(entry));
    expect(unguarded).toEqual([]);
    expect(missing).toEqual([]);
  });

  it("denies every probed destructive spelling", () => {
    const unblocked = MUST_DENY.filter((command) => firstMatch(deny, command) === undefined);
    expect(unblocked).toEqual([]);
  });

  it("denies every probed command that an allow entry would otherwise run", () => {
    const reached = MUST_DENY.filter(
      (command) => firstMatch(allow, command) !== undefined && firstMatch(deny, command) === undefined
    );
    expect(reached).toEqual([]);
  });

  it("leaves the branch workflow and safe inspection out of the deny list", () => {
    const blocked = MUST_PROMPT.flatMap((command) => {
      const denier = firstMatch(deny, command);
      return denier === undefined ? [] : [`${command} <- ${denier}`];
    });
    expect(blocked).toEqual([]);
  });

  it("allows only entries that match a documented shape", () => {
    const violations = allow.flatMap((entry) =>
      entryViolations(entry).map((reason) => `${entry} -> ${reason}`)
    );
    expect(violations).toEqual([]);
  });

  it("refuses broader entries a later edit could add", () => {
    const accepted = BROADER_ENTRIES.filter((entry) => entryViolations(entry).length === 0);
    expect(accepted).toEqual([]);
  });

  it("stages named paths only, never the whole tree", () => {
    const staging = allow.flatMap((entry) => {
      const target = GIT_ADD.exec(entry)?.[1];
      return target === undefined ? [] : [target];
    });
    expect(staging.length).toBeGreaterThan(0);
    expect(staging.filter((target) => !STAGED_PATH.test(target) || WHOLE_TREE.includes(target))).toEqual([]);
  });

  it("keeps the documented workflow runnable", () => {
    // Make-only is the single entry point; git reads, GitHub reads and Track reads carry the branch discipline.
    for (const entry of [
      "Bash(make *)",
      "Bash(git add BRANCH.md)",
      "Bash(git status)",
      "Bash(git status *)",
      "Bash(git diff)",
      "Bash(git diff *)",
      "Bash(git log *)",
      "Bash(git show *)",
      "Bash(git rev-parse *)",
      "Bash(gh pr view *)",
      "Bash(gh run list)",
      "Bash(track report)",
      "Bash(track snapshot *)",
      "Agent"
    ]) {
      expect(allow).toContain(entry);
      expect(entryViolations(entry)).toEqual([]);
    }
  });

  it("grants no background Monitor: its argument bypasses every Bash pattern", () => {
    expect(allow).not.toContain("Monitor");
  });

  it("keeps one grant per entry and no entry in both lists", () => {
    expect(new Set(allow).size).toBe(allow.length);
    expect(new Set(deny).size).toBe(deny.length);
    expect(deny.filter((entry) => allow.includes(entry))).toEqual([]);
  });

  it("grants no Playwright browser tool, which no current workflow step uses", () => {
    expect(allow.filter((entry) => entry.startsWith("mcp__playwright__"))).toEqual([]);
  });
});
