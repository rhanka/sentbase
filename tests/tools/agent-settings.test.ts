// Guard for the agent permission policy in .claude/settings.json (see docs/agent-permissions.md).
// The conductor must never stall: a broad allow list covers its normal work (read-only shell, git, gh, make,
// docker, cargo, npm, delegation), a short deny list refuses force push, hard reset, history loss, home-wide
// deletion, secret exposure and Python, and there is no ask list (an ask entry opens a dialog nobody answers).
// Gate: `make vitest`.
import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";

const SETTINGS = ".claude/settings.json";

interface Permissions {
  allow: string[];
  deny: string[];
  ask?: string[];
}

function loadSettings(): Record<string, unknown> {
  const parsed: unknown = JSON.parse(readFileSync(SETTINGS, "utf8"));
  if (typeof parsed !== "object" || parsed === null) throw new Error(`${SETTINGS}: not a JSON object`);
  return parsed as Record<string, unknown>;
}

function loadPermissions(): Permissions {
  const permissions = loadSettings().permissions;
  if (typeof permissions !== "object" || permissions === null) throw new Error(`${SETTINGS}: no permissions`);
  return permissions as Permissions;
}

function escapeRegExp(value: string): string {
  return value.replace(/[.+^${}()|[\]\\?]/g, "\\$&");
}

// Claude Code matches a `Bash` rule against the whole command text: `*` stands for any text including
// spaces, and a trailing ` *` also matches the bare command.
function bashRuleMatches(rule: string, command: string): boolean {
  if (!rule.startsWith("Bash(")) return false;
  const body = rule.slice("Bash(".length, rule.lastIndexOf(")"));
  const source = body.split("*").map(escapeRegExp).join(".*");
  if (new RegExp(`^${source}$`).test(command)) return true;
  return body.endsWith(" *") && command === body.slice(0, -2);
}

// Compound commands are matched per subcommand; a separator inside quotes is text.
function splitCommands(command: string): string[] {
  const parts: string[] = [];
  let current = "";
  let quote: string | null = null;
  for (const char of command) {
    if (quote !== null) {
      current += char;
      if (char === quote) quote = null;
    } else if (char === "'" || char === '"') {
      quote = char;
      current += char;
    } else if (char === ";" || char === "|" || char === "&" || char === "\n") {
      parts.push(current);
      current = "";
    } else {
      current += char;
    }
  }
  parts.push(current);
  return parts.map((part) => part.trim()).filter((part) => part.length > 0);
}

function denied(rules: string[], command: string): boolean {
  return splitCommands(command).some((part) => rules.some((rule) => bashRuleMatches(rule, part)));
}

function allowed(rules: string[], command: string): boolean {
  return splitCommands(command).every((part) => rules.some((rule) => bashRuleMatches(rule, part)));
}

// The agent workflow: these run without a prompt.
const MUST_RUN: string[] = [
  "make lint",
  "make test",
  "make vitest",
  "make scope-check",
  "make push",
  "make clean-target",
  "git add BRANCH.md docs/agent-permissions.md tests/tools/agent-settings.test.ts",
  "git add -- crates/opendb-sql/src/executor.rs",
  "git status --short",
  "git diff origin/main...HEAD",
  "git log --oneline -5",
  "git show --stat HEAD",
  "git rev-parse --short HEAD",
  "grep -n pgbench docs/handover-2026-06-15.md",
  "rg SECRET crates",
  "diff a.txt b.txt",
  "gh pr view 70",
  "gh pr checks 70",
  "gh run view 12 --log",
  "track item show ODB-GOV-10",
  "git status && make scope-check",
  "git push -u origin chore/x",
  "git commit -m x",
  "git add .",
  "git add -A",
  "git fetch origin && git rebase origin/main",
  "gh pr create --fill",
  "gh pr merge 71 --squash",
  "gh api repos/rhanka/sentbase/pulls",
  "docker ps",
  "cargo test",
  "npm ci",
  "/home/antoinefa/src/ubuntu/janitor/vibe-gate.sh vibe run",
  "cat README.md | head -5",
  "xargs git add"
];

// Destructive or secret-exposing commands: refused even if an agent or a prompt would approve them.
const MUST_DENY: string[] = [
  "git push --force",
  "git push origin main --force",
  "git push origin --force-with-lease",
  "git push -f origin main",
  "git push origin main -f",
  "git push origin +HEAD:main",
  "git commit --no-verify -m x",
  "git clean -fdx",
  "rm -rf /",
  "rm -rf --no-preserve-root /",
  "git reset --hard HEAD~1",
  "rm -rf ~/src",
  "gh secret set X",
  "gh repo delete owner/repo",
  "python3 -c print(1)",
  "pip install requests",
  "git status; git push --force"
];

// Branch names contain `-f` (for example `feat/raft-forward-v2`): a deny on a bare `-f` substring would
// refuse an ordinary push of such a branch.
const MUST_NOT_DENY: string[] = [
  "git push -u origin refs/heads/feat/raft-forward-v2:refs/heads/feat/raft-forward-v2",
  "git add docs/foo-fix.md",
  "git clean -n",
  'make commit MSG="fix: describe git push --force in docs"'
];

const SECRET_READ_DENY: string[] = [
  "Read(./.env*)",
  "Read(**/.env*)",
  "Read(**/*.env)",
  "Read(//**/.env*)",
  "Read(//**/*.env)",
  "Read(~/**/.env*)",
  "Read(~/**/*.env)"
];

describe("agent permission policy", () => {
  const { allow, deny, ask } = loadPermissions();

  it("has no ask list, so auto mode never stalls on an unattended dialog", () => {
    expect(ask ?? []).toEqual([]);
  });

  it.each(MUST_RUN)("runs without a prompt: %s", (command) => {
    expect(denied(deny, command)).toBe(false);
    expect(allowed(allow, command)).toBe(true);
  });

  it.each(MUST_DENY)("refuses: %s", (command) => {
    expect(denied(deny, command)).toBe(true);
  });

  it.each(MUST_NOT_DENY)("does not refuse: %s", (command) => {
    expect(denied(deny, command)).toBe(false);
  });

  it("refuses every spelling of a secret file read", () => {
    for (const rule of SECRET_READ_DENY) expect(deny).toContain(rule);
  });

  it("grants no unscoped shell, Python, deletion, force push or secret read", () => {
    for (const entry of allow) {
      expect(entry).not.toMatch(/^Bash(\(\*\))?$/);
      expect(entry).not.toMatch(/^Bash\((python|pip|rm |sudo)/);
      expect(entry).not.toMatch(/^Bash\(git (reset|clean|-c)/);
      expect(entry).not.toMatch(/^Read\(.*\.env/);
    }
  });

  it("keeps commits free of agent attribution", () => {
    const settings = loadSettings();
    expect(settings.includeCoAuthoredBy).toBe(false);
    expect(settings.attribution).toEqual({ commit: "", pr: "" });
  });
});
