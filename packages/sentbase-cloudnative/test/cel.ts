// Interpret only the CEL constructs used in the selected policy tests. Unknown constructs fail the test.
// A hand-written lexer, recursive-descent parser and evaluator: no compiler API, and the expression string is
// never evaluated as JavaScript (no eval, no Function).
type Scope = Record<string, any>;
type Node =
  | { kind: "literal"; value: unknown }
  | { kind: "identifier"; name: string }
  | { kind: "member"; target: Node; name: string }
  | { kind: "index"; target: Node; index: Node }
  | { kind: "unary"; operator: "!"; operand: Node }
  | { kind: "binary"; operator: string; left: Node; right: Node }
  | { kind: "ternary"; condition: Node; whenTrue: Node; whenFalse: Node }
  | { kind: "list"; items: Node[] }
  | { kind: "call"; callee: Node; args: Node[] };
type Token =
  | { kind: "literal"; text: string; value: string | number | boolean | null }
  | { kind: "identifier"; text: string }
  | { kind: "punctuation"; text: string };
// CEL quantity: a number with an optional unit suffix, normalised to a plain number for ordering.
type Quantity = { value: number };
// Precedence levels, loosest first. Each level is left-associative.
const levels: { operators: string[]; comparison: boolean }[] = [
  { operators: ["||"], comparison: false },
  { operators: ["&&"], comparison: false },
  { operators: ["==", "!=", "<", "<=", ">", ">=", "in"], comparison: true },
  { operators: ["+"], comparison: false },
];
const units: [string, number][] = [
  ["Ki", 2 ** 10],
  ["Mi", 2 ** 20],
  ["Gi", 2 ** 30],
  ["Ti", 2 ** 40],
  ["Pi", 2 ** 50],
  ["k", 1e3],
  ["M", 1e6],
  ["G", 1e9],
  ["T", 1e12],
  ["P", 1e15],
];
// Every rejection names the construct and quotes the offending source, so a policy test fails loudly.
function invalid(kind: string, source: string, at: number) {
  return new Error("Unmodeled CEL " + kind + " near character " + at + " of " + JSON.stringify(source));
}
function lex(source: string): Token[] {
  const tokens: Token[] = [];
  let at = 0;
  while (at < source.length) {
    const start = at;
    const char = source[at]!;
    at += 1;
    if (/\s/.test(char)) continue;
    if (char === "'" || char === '"') {
      const escapes: Record<string, string> = { n: "\n", t: "\t", r: "\r", "\\": "\\", "'": "'", '"': '"' };
      let text = "";
      while (at < source.length && source[at] !== char) {
        const escape = source[at] === "\\" ? source[at + 1] : undefined;
        if (escape !== undefined) {
          if (!Object.hasOwn(escapes, escape)) throw invalid("escape sequence", source, at);
          text += escapes[escape];
          at += 2;
        } else {
          text += source[at];
          at += 1;
        }
      }
      if (at >= source.length) throw invalid("unterminated string", source, start);
      at += 1;
      tokens.push({ kind: "literal", text: source.slice(start, at), value: text });
      continue;
    }
    if (/[0-9]/.test(char)) {
      while (at < source.length && /[0-9]/.test(source[at]!)) at += 1;
      if (source[at] === ".") {
        at += 1;
        while (at < source.length && /[0-9]/.test(source[at]!)) at += 1;
      }
      // A trailing identifier would be a suffixed or invalid literal; this evaluator models plain numbers only.
      if (at < source.length && /[A-Za-z_]/.test(source[at]!)) throw invalid("numeric literal", source, start);
      const text = source.slice(start, at);
      tokens.push({ kind: "literal", text, value: Number(text) });
      continue;
    }
    if (/[A-Za-z_]/.test(char)) {
      while (at < source.length && /[A-Za-z0-9_]/.test(source[at]!)) at += 1;
      const text = source.slice(start, at);
      if (text === "true" || text === "false") tokens.push({ kind: "literal", text, value: text === "true" });
      else if (text === "null") tokens.push({ kind: "literal", text, value: null });
      else tokens.push({ kind: "identifier", text });
      continue;
    }
    const two = source.slice(start, at + 1);
    if (["||", "&&", "==", "!=", "<=", ">="].includes(two)) {
      tokens.push({ kind: "punctuation", text: two });
      at += 1;
      continue;
    }
    // A single `=`, `&`, `|` or `/` is not a CEL construct this evaluator models; neither is `-`.
    if ("?!<>+().,[]:".includes(char)) {
      tokens.push({ kind: "punctuation", text: char });
      continue;
    }
    throw invalid("token " + JSON.stringify(char), source, start);
  }
  return tokens;
}
function parse(source: string): Node {
  const tokens = lex(source);
  let at = 0;
  const peek = (text: string) => {
    const token = tokens[at];
    if (token?.text !== text) return false;
    at += 1;
    return true;
  };
  const fail = (): never => {
    const token = tokens[at];
    const text = token ? "construct " + JSON.stringify(token.text) : "unexpected end";
    const previous = tokens[at - 1];
    throw invalid(previous ? text + " after " + JSON.stringify(previous.text) : text, source, at);
  };
  const expression = (): Node => ternary();
  const ternary = (): Node => {
    const condition = level(0);
    if (!peek("?")) return condition;
    // Only the taken branch is evaluated, so both branches still have to parse.
    const whenTrue = ternary();
    if (!peek(":")) throw invalid("ternary", source, at);
    return { kind: "ternary", condition, whenTrue, whenFalse: ternary() };
  };
  const level = (group: number): Node => {
    const current = levels[group];
    if (!current) return unary();
    let left = level(group + 1);
    for (;;) {
      const token = tokens[at];
      if (!token || !current.operators.includes(token.text)) return left;
      if (token.kind === "identifier" && token.text !== "in") return left;
      at += 1;
      // `a < b < c` is not a CEL construct: chain/repeat it only if the next operator is one of this level's.
      const right = level(group + 1);
      if (current.comparison) {
        const next = tokens[at];
        if (next && current.operators.includes(next.text))
          throw invalid("comparison chain " + JSON.stringify(token.text) + "," + JSON.stringify(next.text), source, at);
      }
      left = { kind: "binary", operator: token.text, left, right };
    }
  };
  const unary = (): Node => {
    if (peek("!")) return { kind: "unary", operator: "!", operand: unary() };
    return postfix();
  };
  const postfix = (): Node => {
    let node = primary();
    for (;;) {
      if (peek(".")) {
        const token = tokens[at];
        if (token?.kind !== "identifier") throw invalid("member name", source, at);
        at += 1;
        node = { kind: "member", target: node, name: token.text };
      } else if (peek("[")) {
        const index = expression();
        if (!peek("]")) throw invalid("index expression", source, at);
        node = { kind: "index", target: node, index };
      } else if (peek("(")) {
        const args: Node[] = [];
        if (!peek(")")) {
          do args.push(expression());
          while (peek(","));
          if (!peek(")")) throw invalid("call arguments", source, at);
        }
        node = { kind: "call", callee: node, args };
      } else return node;
    }
  };
  const primary = (): Node => {
    const token = tokens[at];
    if (!token) return fail();
    if (token.kind === "literal") {
      at += 1;
      return { kind: "literal", value: token.value };
    }
    if (token.kind === "identifier") {
      at += 1;
      return { kind: "identifier", name: token.text };
    }
    if (peek("(")) {
      const inner = expression();
      if (!peek(")")) throw invalid("parenthesised expression", source, at);
      return inner;
    }
    if (peek("[")) {
      const items: Node[] = [];
      if (!peek("]")) {
        do items.push(expression());
        while (peek(","));
        if (!peek("]")) throw invalid("array literal", source, at);
      }
      return { kind: "list", items };
    }
    return fail();
  };
  const root = expression();
  if (at !== tokens.length) fail();
  return root;
}
// Property access on a missing receiver yields undefined.
function member(target: any, name: string) {
  return target?.[name];
}
function quantity(value: unknown): Quantity {
  const match = typeof value === "string" ? /^([0-9]+(?:\.[0-9]+)?)(.*)$/.exec(value) : null;
  if (!match) throw new Error("Unmodeled CEL quantity " + JSON.stringify(value));
  const suffix = /^([KMGTP]i|[kMGTP])?B?$/.exec(match[2]!);
  const unit = suffix?.[1] ? units.find(([name]) => name === suffix[1]) : undefined;
  if (!suffix || (suffix[1] && !unit)) throw new Error("Unmodeled CEL quantity " + JSON.stringify(value));
  return { value: Number(match[1]) * (unit ? unit[1] : 1) };
}
function isQuantity(value: unknown): value is Quantity {
  return typeof value === "object" && value !== null && typeof (value as Quantity).value === "number";
}
function compare(left: unknown, right: unknown) {
  if (!isQuantity(left) || !isQuantity(right))
    throw new Error("Unmodeled CEL quantity comparison " + JSON.stringify(left) + " / " + JSON.stringify(right));
  if (left.value < right.value) return -1;
  return left.value > right.value ? 1 : 0;
}
export function evaluate(expression: string, scope: Scope) {
  const run = (node: Node, vars: Scope): any => {
    switch (node.kind) {
      case "literal":
        return node.value;
      case "identifier":
        return vars[node.name];
      case "member":
        return member(run(node.target, vars), node.name);
      case "index":
        return member(run(node.target, vars), run(node.index, vars));
      case "list":
        return node.items.map((item) => run(item, vars));
      case "unary":
        return !run(node.operand, vars);
      case "ternary":
        return run(run(node.condition, vars) ? node.whenTrue : node.whenFalse, vars);
      case "binary": {
        const lhs = run(node.left, vars);
        switch (node.operator) {
          case "&&":
            return lhs && run(node.right, vars);
          case "||":
            return lhs || run(node.right, vars);
          case "==":
            return lhs === run(node.right, vars);
          case "!=":
            return lhs !== run(node.right, vars);
          case "<":
            return lhs < run(node.right, vars);
          case "<=":
            return lhs <= run(node.right, vars);
          case ">":
            return lhs > run(node.right, vars);
          case ">=":
            return lhs >= run(node.right, vars);
          case "+":
            return lhs + run(node.right, vars);
          case "in": {
            const collection = run(node.right, vars);
            return Array.isArray(collection) ? collection.includes(lhs) : Object.hasOwn(collection, lhs);
          }
        }
        throw Error("Unmodeled CEL operator " + node.operator + " in " + JSON.stringify(expression));
      }
      case "call": {
        if (node.callee.kind === "identifier") {
          const [only] = node.args.map((argument) => run(argument, vars));
          switch (node.callee.name) {
            case "has":
              if (node.args.length !== 1) throw invalid("has() arguments", expression, 0);
              return only !== undefined;
            case "int":
              if (node.args.length !== 1) throw invalid("int() arguments", expression, 0);
              return Number(only);
            case "quantity":
              if (node.args.length !== 1) throw invalid("quantity() arguments", expression, 0);
              return quantity(only);
          }
          throw Error("Unmodeled CEL global function " + node.callee.name + " in " + JSON.stringify(expression));
        }
        if (node.callee.kind !== "member")
          throw Error("Unmodeled CEL call target " + node.callee.kind + " in " + JSON.stringify(expression));
        const name = node.callee.name;
        const receiver = run(node.callee.target, vars);
        // Macro arguments stay unevaluated: the first names the loop variable, the second runs per element in a
        // child scope carrying that name.
        if (name === "all" || name === "exists" || name === "filter") {
          const [binding, predicate] = node.args;
          if (node.args.length !== 2 || binding?.kind !== "identifier")
            throw Error("Unmodeled CEL macro " + name + " in " + JSON.stringify(expression));
          const bound = (item: unknown) => run(predicate!, { ...vars, [binding.name]: item });
          if (name === "all") return receiver.every(bound);
          return name === "exists" ? receiver.some(bound) : receiver.filter(bound);
        }
        const [only] = node.args.map((argument) => run(argument, vars));
        switch (name) {
          case "size":
            return Array.isArray(receiver) ? receiver.length : Object.keys(receiver).length;
          case "matches":
            return new RegExp(String(only).replace("[:space:]", "\\s")).test(receiver);
          case "endsWith":
            return receiver.endsWith(only);
          case "compareTo":
            return compare(receiver, only);
          case "isGreaterThan":
            return compare(receiver, only) > 0;
        }
        throw Error("Unmodeled CEL member function " + name + " in " + JSON.stringify(expression));
      }
    }
    throw Error("Unmodeled CEL node " + (node as { kind: string }).kind + " in " + JSON.stringify(expression));
  };
  return run(parse(expression), scope);
}
