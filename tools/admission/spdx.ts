// SPDX 2.3 licence expression parser and evaluator (D-A policy, DESIGN-LOT-0.2.r2 §3.5).
// Two phases: the whole input must parse, then the complete tree is evaluated. No short-circuit.

export type LicenceNode =
  | { kind: "leaf"; id: string; plus: boolean; exception: string | null }
  | { kind: "and"; left: LicenceNode; right: LicenceNode }
  | { kind: "or"; left: LicenceNode; right: LicenceNode };

export interface LicencePolicy {
  allow: string[];
  copyleftFamilies: string[];
  networkCopyleftFamilies: string[];
  sourceAvailableFamilies: string[];
}

export type LicenceReasonClass =
  | "source-available"
  | "network-copyleft"
  | "copyleft"
  | "licence-not-allowed"
  | "licence-unknown";

const SEVERITY: LicenceReasonClass[] = [
  "source-available",
  "network-copyleft",
  "copyleft",
  "licence-not-allowed",
  "licence-unknown",
];

// ids are compared case-insensitively; the deployment rules are upper-case.
// SPDX `idstring`: letters, digits, `.` and `-`. `+` is the operator that follows the id, and the
// `DocumentRef-…:LicenseRef-…` form is the only place a colon may appear.
const ID = /^[A-Za-z0-9][A-Za-z0-9.-]*$/;
const REFERENCE = /^(?:DocumentRef-[A-Za-z0-9.-]+:)?LicenseRef-[A-Za-z0-9.-]+$/;
// `NONE` and `NOASSERTION` are field values of an SPDX document, never valid ids in an expression.
const UNASSERTED = /^(NONE|NOASSERTION)$/;

function isIdString(value: string): boolean {
  return ID.test(value) || REFERENCE.test(value);
}

interface Token {
  type: "id" | "(" | ")" | "AND" | "OR" | "WITH" | "+" | "/";
  value: string;
}

function tokenize(input: string): Token[] {
  const tokens: Token[] = [];
  let index = 0;
  while (index < input.length) {
    const char = input[index]!;
    if (/\s/.test(char)) {
      index += 1;
      continue;
    }
    if (char === "(" || char === ")" || char === "+" || char === "/") {
      tokens.push({ type: char, value: char });
      index += 1;
      continue;
    }
    const match = /^(?:DocumentRef-[A-Za-z0-9.-]+:)?[A-Za-z0-9][A-Za-z0-9.-]*/.exec(input.slice(index));
    if (!match) throw new Error(`invalid SPDX expression at ${index}`);
    const value = match[0];
    // Operators are upper-case only: `or` is a licence id, not an operator.
    if (value === "AND" || value === "OR" || value === "WITH") tokens.push({ type: value, value });
    else if (!isIdString(value)) throw new Error(`invalid SPDX id ${value}`);
    else tokens.push({ type: "id", value });
    index += value.length;
  }
  return tokens;
}

class Parser {
  private position = 0;
  constructor(private readonly tokens: Token[]) {}

  private peek(): Token | undefined {
    return this.tokens[this.position];
  }

  private take(type: Token["type"]): Token | undefined {
    const token = this.peek();
    if (token?.type !== type) return undefined;
    this.position += 1;
    return token;
  }

  parse(): LicenceNode {
    const node = this.parseOr();
    if (this.position !== this.tokens.length) throw new Error("invalid SPDX expression: trailing input");
    return node;
  }

  private parseOr(): LicenceNode {
    let left = this.parseAnd();
    while (this.take("OR")) left = { kind: "or", left, right: this.parseAnd() };
    return left;
  }

  private parseAnd(): LicenceNode {
    let left = this.parseTerm();
    while (this.take("AND")) left = { kind: "and", left, right: this.parseTerm() };
    return left;
  }

  // `+` and `WITH` bind tighter than AND/OR and attach to one bare id: `(MIT)+` and `(MIT) WITH x`
  // are syntax errors.
  private parseTerm(): LicenceNode {
    const open = this.take("(");
    if (open) {
      const node = this.parseOr();
      if (!this.take(")")) throw new Error("invalid SPDX expression: unclosed parenthesis");
      return node;
    }
    const id = this.take("id");
    if (!id) throw new Error("invalid SPDX expression: expected a licence id");
    // `NONE` and `NOASSERTION` are not refused here: the expression parses, and the leaf is what
    // makes it unusable (`valid: false`), which is a refusal, not a syntax error.
    let node: LicenceNode = { kind: "leaf", id: id.value, plus: false, exception: null };
    if (this.take("+")) node = { ...node, plus: true };
    if (this.take("WITH")) {
      const exception = this.take("id");
      if (!exception) throw new Error("invalid SPDX expression: expected an exception id");
      node = { ...node, exception: exception.value };
    }
    return node;
  }
}

// Cargo's legacy `A/B` form is read as `A OR B`, and only between two bare ids.
function normalizeSlash(tokens: Token[]): Token[] {
  if (!tokens.some((token) => token.type === "/")) return tokens;
  const parts: Token[][] = [[]];
  for (const token of tokens) {
    if (token.type === "/") parts.push([]);
    else parts.at(-1)!.push(token);
  }
  const single = (part: Token[]) => part.length === 1 && part[0]!.type === "id";
  // `MIT/` and `/MIT` mean "MIT only": the direction is written, the empty side is not an id.
  if (parts.length === 2 && parts.some((part) => part.length === 0)) {
    const filled = parts.find((part) => part.length > 0) ?? [];
    if (!single(filled)) throw new Error("invalid SPDX expression: unsupported slash");
    return [filled[0]!];
  }
  if (parts.length !== 2 || !parts.every(single)) throw new Error("invalid SPDX expression: unsupported slash");
  return [parts[0]![0]!, { type: "OR", value: "OR" }, parts[1]![0]!];
}

export function parseExpression(input: string): LicenceNode {
  if (!input.trim()) throw new Error("invalid SPDX expression: empty input");
  const tokens = normalizeSlash(tokenize(input));
  return new Parser(tokens).parse();
}

type Leaf = Extract<LicenceNode, { kind: "leaf" }>;

function leaves(node: LicenceNode): Leaf[] {
  if (node.kind === "leaf") return [node];
  return [...leaves(node.left), ...leaves(node.right)];
}

function isUnasserted(leaf: Leaf): boolean {
  return UNASSERTED.test(leaf.id.toUpperCase()) || /^LICENSEREF-/i.test(leaf.id) || /^DOCUMENTREF-/i.test(leaf.id);
}

/**
 * True when the leaf is allowed on its own: a bare (`+`, `WITH`, `LicenseRef`) unasserted-free id
 * of the allow-list. Any other id is false, so an unknown id can never be admitted.
 */
function leafAllowed(leaf: Leaf, allowed: Set<string>): boolean {
  return !leaf.plus && !leaf.exception && !isUnasserted(leaf) && allowed.has(leaf.id.toUpperCase());
}

/**
 * A leaf is allowed only as a bare allow-listed id: `+`, `WITH`, `NONE`, `NOASSERTION`,
 * `LicenseRef-*` and any id outside the allow-list are false. The whole tree is evaluated: no
 * short-circuit can hide a false leaf.
 */
function evaluateNode(node: LicenceNode, allowed: Set<string>): boolean {
  if (node.kind === "leaf") return leafAllowed(node, allowed);
  const left = evaluateNode(node.left, allowed);
  const right = evaluateNode(node.right, allowed);
  return node.kind === "and" ? left && right : left || right;
}

function isInvalidLeaf(leaf: Leaf, policy: Partial<LicencePolicy> & { allow: string[] }): boolean {
  return isUnasserted(leaf) || !knownId(leaf.id, policy);
}

/**
 * Minimal failing leaves of an expression tree: a satisfied subtree contributes nothing; an `AND`
 * contributes only its failing sides; an `OR` contributes both sides only when both fail.
 */
function failingLeaves(node: LicenceNode, allowed: Set<string>): Leaf[] {
  if (evaluateNode(node, allowed)) return [];
  if (node.kind === "leaf") return [node];
  return [...failingLeaves(node.left, allowed), ...failingLeaves(node.right, allowed)];
}

export function evaluateExpression(
  expression: string,
  policy: Partial<LicencePolicy> & { allow: string[] },
): { valid: boolean; allowed: boolean } {
  let tree: LicenceNode;
  try {
    tree = parseExpression(expression);
  } catch {
    return { valid: false, allowed: false };
  }
  const allowed = new Set(policy.allow.map((id) => id.toUpperCase()));
  // An unasserted or unknown id anywhere makes the expression unusable: `MIT OR NOASSERTION` says
  // nothing about the licence of the package, so the result is invalid rather than "MIT applies".
  if (leaves(tree).some((leaf) => isInvalidLeaf(leaf, policy))) return { valid: false, allowed: false };
  return { valid: true, allowed: evaluateNode(tree, allowed) };
}

// Family membership is the prefix `<FAMILY>-` anchored at the start of the id.
function familyOf(id: string, policy: Partial<LicencePolicy>): LicenceReasonClass {
  const upper = id.toUpperCase();
  const has = (families: string[] = []) =>
    families.some((family) => upper === family.toUpperCase() || upper.startsWith(`${family.toUpperCase()}-`));
  if (has(policy.sourceAvailableFamilies)) return "source-available";
  if (has(policy.networkCopyleftFamilies)) return "network-copyleft";
  if (has(policy.copyleftFamilies)) return "copyleft";
  return "licence-not-allowed";
}

/**
 * Reason classes for an expression that fails evaluation: the most severe recognised refusal (if
 * any) plus `licence-unknown` when any unasserted/unknown leaf is present, or `[]` when valid and
 * satisfied. Ordered most severe first.
 */
export function reasonClassesFor(
  expression: string,
  policy: Partial<LicencePolicy> & { allow: string[] },
): LicenceReasonClass[] {
  let tree: LicenceNode;
  try {
    tree = parseExpression(expression);
  } catch {
    return ["licence-unknown"];
  }
  const allowed = new Set(policy.allow.map((id) => id.toUpperCase()));
  const invalid = leaves(tree).filter((leaf) => isInvalidLeaf(leaf, policy));
  const satisfied = evaluateNode(tree, allowed);
  if (invalid.length === 0 && satisfied) return [];
  const toClassify = [...failingLeaves(tree, allowed), ...invalid];
  const classes = new Set<LicenceReasonClass>();
  for (const leaf of toClassify) {
    classes.add(isInvalidLeaf(leaf, policy) ? "licence-unknown" : familyOf(leaf.id, policy));
  }
  const result: LicenceReasonClass[] = [];
  const recognised = SEVERITY.filter((reason) => reason !== "licence-unknown").find((reason) => classes.has(reason));
  if (recognised) result.push(recognised);
  if (classes.has("licence-unknown")) result.push("licence-unknown");
  return result.length > 0 ? result : ["licence-unknown"];
}

/**
 * Class of the most severe leaf that makes the expression false, or null when it is valid and
 * satisfied. Only leaves of minimal failing subtrees (plus any invalid/unasserted leaves) are
 * classified: an `OR` satisfied by an allowed branch returns null, and an optional branch never
 * overrides the mandatory refusal of a failing conjunct.
 * Order: source-available > network-copyleft > copyleft > licence-not-allowed > licence-unknown.
 */
export function reasonClassFor(
  expression: string,
  policy: Partial<LicencePolicy> & { allow: string[] },
): LicenceReasonClass | null {
  return reasonClassesFor(expression, policy)[0] ?? null;
}

// A leaf is known when it is an allow-listed SPDX id, a policy family, or any other id of the SPDX
// licence list. `LicenseRef-*` and ids outside that list are by construction unasserted here.
function knownId(id: string, policy: Partial<LicencePolicy> & { allow: string[] }): boolean {
  const upper = id.toUpperCase();
  if (policy.allow.some((entry) => entry.toUpperCase() === upper)) return true;
  const families = [
    ...(policy.copyleftFamilies ?? []),
    ...(policy.networkCopyleftFamilies ?? []),
    ...(policy.sourceAvailableFamilies ?? []),
  ];
  if (families.some((family) => upper === family.toUpperCase() || upper.startsWith(`${family.toUpperCase()}-`))) {
    return true;
  }
  return KNOWN_SPDX_IDS.has(upper);
}

// The SPDX 3.2 licence identifiers the register may encounter. A leaf outside this set and outside
// the policy is an invented id, never a valid licence: it is `licence-unknown`, not "not allowed".
const KNOWN_SPDX_IDS: ReadonlySet<string> = new Set(
  [
    "0BSD", "AFL-1.1", "AFL-1.2", "AFL-2.0", "AFL-2.1", "AFL-3.0", "AGPL-1.0-only", "AGPL-1.0-or-later",
    "AGPL-3.0-only", "AGPL-3.0-or-later", "Apache-1.0", "Apache-1.1", "Apache-2.0", "APSL-2.0", "Artistic-1.0",
    "Artistic-2.0", "BSD-1-Clause", "BSD-2-Clause", "BSD-2-Clause-Patent", "BSD-3-Clause", "BSD-3-Clause-Clear",
    "BSD-4-Clause", "BSL-1.0", "BUSL-1.1", "bzip2-1.0.6", "CC-BY-3.0", "CC-BY-4.0", "CC-BY-SA-3.0", "CC-BY-SA-4.0",
    "CC0-1.0", "CDDL-1.0", "CDDL-1.1", "CDLA-Permissive-2.0", "ClArtistic", "CPL-1.0", "curl", "EPL-1.0", "EPL-2.0",
    "EUPL-1.1", "EUPL-1.2", "GFDL-1.3-only", "GFDL-1.3-or-later", "GPL-1.0-only", "GPL-1.0-or-later",
    "GPL-2.0-only", "GPL-2.0-or-later", "GPL-3.0-only", "GPL-3.0-or-later", "HPND", "ICU", "IJG", "ISC",
    "JSON", "LGPL-2.0-only", "LGPL-2.0-or-later", "LGPL-2.1-only", "LGPL-2.1-or-later", "LGPL-3.0-only",
    "LGPL-3.0-or-later", "Libpng", "MIT", "MIT-0", "MPL-1.0", "MPL-1.1", "MPL-2.0", "MS-PL", "NCSA", "OFL-1.1",
    "OpenSSL", "OSL-3.0", "PostgreSQL", "Python-2.0", "Ruby", "SSPL-1.0", "TCL", "Unicode-3.0", "Unlicense",
    "UPL-1.0", "Vim", "W3C", "WTFPL", "X11", "Zlib", "ZPL-2.0", "Commons-Clause",
  ].map((id) => id.toUpperCase()),
);
