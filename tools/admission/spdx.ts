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
const ID = /^[A-Za-z0-9][A-Za-z0-9.+-]*$/;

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
    const match = /^[A-Za-z0-9][A-Za-z0-9.+-]*/.exec(input.slice(index));
    if (!match) throw new Error(`invalid SPDX expression at ${index}`);
    const value = match[0];
    // Operators are upper-case only: `or` is a licence id, not an operator.
    if (value === "AND" || value === "OR" || value === "WITH") tokens.push({ type: value, value });
    // An id may carry a trailing `+` as one token (legacy form) or a separate one.
    else if (!ID.test(value)) throw new Error(`invalid SPDX id ${value}`);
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

  // `+` and `WITH` bind tighter than AND/OR and attach to one leaf.
  private parseTerm(): LicenceNode {
    let node: LicenceNode;
    const open = this.take("(");
    if (open) {
      node = this.parseOr();
      if (!this.take(")")) throw new Error("invalid SPDX expression: unclosed parenthesis");
    } else {
      const id = this.take("id");
      if (!id) throw new Error("invalid SPDX expression: expected a licence id");
      node = { kind: "leaf", id: id.value, plus: false, exception: null };
    }
    if (node.kind === "leaf") {
      if (this.take("+")) node = { ...node, plus: true };
      if (this.take("WITH")) {
        const exception = this.take("id");
        if (!exception) throw new Error("invalid SPDX expression: expected an exception id");
        node = { ...node, exception: exception.value };
      }
    }
    return node;
  }
}

// Cargo's legacy `A/B` form is read as `A OR B`, and only between two ids.
function normalizeSlash(tokens: Token[]): Token[] {
  if (!tokens.some((token) => token.type === "/")) return tokens;
  const parts: Token[][] = [[]];
  for (const token of tokens) {
    if (token.type === "/") parts.push([]);
    else parts.at(-1)!.push(token);
  }
  const single = (part: Token[]) =>
    part.length === 1 && part[0]!.type === "id" && !/[+/]$/.test(part[0]!.value);
  if (parts.length !== 2 || !parts.every(single)) throw new Error("invalid SPDX expression: unsupported slash");
  return [parts[0]![0]!, { type: "OR", value: "OR" }, parts[1]![0]!];
}

export function parseExpression(input: string): LicenceNode {
  if (!input.trim()) throw new Error("invalid SPDX expression: empty input");
  const tokens = normalizeSlash(tokenize(input));
  return new Parser(tokens).parse();
}

function evaluateNode(node: LicenceNode, allowed: Set<string>): boolean {
  if (node.kind === "and") return evaluateNode(node.left, allowed) && evaluateNode(node.right, allowed);
  if (node.kind === "or") return evaluateNode(node.left, allowed) || evaluateNode(node.right, allowed);
  // A leaf is allowed only as a bare id: `+` and `WITH` are never in the allow-list.
  if (node.plus || node.exception) return false;
  return allowed.has(node.id.toUpperCase());
}

export function evaluateExpression(
  expression: string,
  policy: { allow: string[] },
): { valid: boolean; allowed: boolean } {
  let tree: LicenceNode;
  try {
    tree = parseExpression(expression);
  } catch {
    return { valid: false, allowed: false };
  }
  const allowed = new Set(policy.allow.map((id) => id.toUpperCase()));
  return { valid: true, allowed: evaluateNode(tree, allowed) };
}

type Leaf = Extract<LicenceNode, { kind: "leaf" }>;

function leaves(node: LicenceNode): Leaf[] {
  if (node.kind === "leaf") return [node];
  return [...leaves(node.left), ...leaves(node.right)];
}

// Family membership is the prefix `<FAMILY>-` anchored at the start of the id.
function familyOf(id: string, policy: LicencePolicy): LicenceReasonClass {
  const upper = id.toUpperCase();
  const has = (families: string[]) =>
    families.some((family) => upper === family.toUpperCase() || upper.startsWith(`${family.toUpperCase()}-`));
  if (has(policy.sourceAvailableFamilies)) return "source-available";
  if (has(policy.networkCopyleftFamilies)) return "network-copyleft";
  if (has(policy.copyleftFamilies)) return "copyleft";
  return "licence-not-allowed";
}

/**
 * Class of the most severe leaf that makes the expression false, or null when it is allowed.
 * Order: source-available > network-copyleft > copyleft > licence-not-allowed > licence-unknown.
 */
export function reasonClassFor(expression: string, policy: LicencePolicy): LicenceReasonClass | null {
  let tree: LicenceNode;
  try {
    tree = parseExpression(expression);
  } catch {
    return "licence-unknown";
  }
  if (evaluateNode(tree, new Set(policy.allow.map((id) => id.toUpperCase())))) return null;
  const classes = new Set<LicenceReasonClass>();
  for (const leaf of leaves(tree)) {
    const upper = leaf.id.toUpperCase();
    const known = !/^(NONE|NOASSERTION)$/.test(upper) && !upper.startsWith("LICENSEREF-");
    if (!known) classes.add("licence-unknown");
    else classes.add(familyOf(leaf.id, policy));
  }
  return SEVERITY.find((reason) => classes.has(reason)) ?? "licence-unknown";
}
