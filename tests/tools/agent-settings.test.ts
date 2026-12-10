// Guard for the agent permission policy. .claude/settings.json is the only place where an agent gains
// command authority, so every edit must keep the ODB-GOV-10 deny list complete and the allow list narrow.
// Policy and rationale: docs/agent-permissions.md. Gate: `make vitest`.
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

const SETTINGS = ".claude/settings.json";

// Destructive commands named by ODB-GOV-10. Removing one of these lines fails this test.
const REQUIRED_DENY = [
  "Bash(git push --force*)",
  "Bash(git push -f*)",
  "Bash(git reset --hard*)",
  "Bash(git clean*)",
  "Bash(git add .)",
  "Bash(git add -A*)",
  "Bash(git commit --no-verify*)",
  "Bash(rm -rf /*)",
  "Bash(docker system prune*)",
  "Bash(gh repo delete*)",
  "Bash(gh repo archive*)",
  "Bash(kubectl *)",
  "Read(./.env*)",
  "Read(**/.env*)",
  "Bash(python*)",
  "Bash(pip*)"
] as const;

// A permission pattern cannot inspect the arguments that follow an allowed prefix, so the two spellings that
// step outside a scoped path are refused on their own: `..` through an allowed directory, and a read command
// told to write its output to a file.
const HARDENING_DENY = ["Bash(git add *..*)", "Bash(git *--output*)"] as const;

// An allow entry matching one of these patterns re-opens a hole the deny list already closes: a deny entry
// guards one spelling, so a broader allow entry can still reach the same effect through another one.
const FORBIDDEN_ALLOW: ReadonlyArray<readonly [RegExp, string]> = [
  [/^Bash\(git add (\*|\.(\)|$|\s|\/)|-|:\/)/, "whole-tree staging or a git add option instead of a path"],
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
const SCOPED_PATH = /^[A-Za-z0-9._/-]+(\/\*)?$/;

// A staging target is scoped when it names a path: no option, no absolute path, no whole-tree spelling.
function isScopedTarget(target: string): boolean {
  if (target.startsWith("-") || target.startsWith("/")) return false;
  if ([".", "./", "*", ":/"].includes(target)) return false;
  if (!SCOPED_PATH.test(target)) return false;
  return !target.includes("**") && !target.split("/").includes("..");
}

interface Settings {
  permissions: { allow: string[]; deny: string[] };
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((entry) => typeof entry === "string");
}

function loadSettings(): Settings {
  const parsed: unknown = JSON.parse(readFileSync(SETTINGS, "utf8"));
  if (typeof parsed !== "object" || parsed === null) throw new Error(`${SETTINGS}: not a JSON object`);
  const permissions = (parsed as { permissions?: unknown }).permissions;
  if (typeof permissions !== "object" || permissions === null) {
    throw new Error(`${SETTINGS}: missing permissions object`);
  }
  const { allow, deny } = permissions as { allow?: unknown; deny?: unknown };
  if (!isStringArray(allow) || !isStringArray(deny)) {
    throw new Error(`${SETTINGS}: permissions.allow and permissions.deny must be string arrays`);
  }
  return { permissions: { allow, deny } };
}

describe("agent permission policy", () => {
  const { allow, deny } = loadSettings().permissions;

  it("keeps every destructive deny entry from ODB-GOV-10", () => {
    const missing = REQUIRED_DENY.filter((entry) => !deny.includes(entry));
    expect(missing).toEqual([]);
  });

  it("keeps the traversal and output redirection guards", () => {
    expect(HARDENING_DENY.filter((entry) => !deny.includes(entry))).toEqual([]);
  });

  it("allows no entry that matches a forbidden pattern", () => {
    const violations = allow.flatMap((entry) =>
      FORBIDDEN_ALLOW.filter(([pattern]) => pattern.test(entry)).map(([, reason]) => `${entry} -> ${reason}`)
    );
    expect(violations).toEqual([]);
  });

  it("stages named paths only, never the whole tree", () => {
    const staging = allow.flatMap((entry) => {
      const target = GIT_ADD.exec(entry)?.[1];
      return target === undefined ? [] : [target];
    });
    expect(staging.length).toBeGreaterThan(0);
    expect(staging.filter((target) => !isScopedTarget(target))).toEqual([]);
  });

  it("keeps the documented workflow runnable", () => {
    // Make-only is the single entry point; git reads, GitHub reads and Track reads carry the branch discipline.
    for (const entry of ["Bash(make *)", "Bash(git status*)", "Bash(git diff*)", "Bash(git log*)",
      "Bash(git rev-parse*)", "Bash(gh pr view*)", "Bash(track report*)"]) {
      expect(allow).toContain(entry);
    }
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
