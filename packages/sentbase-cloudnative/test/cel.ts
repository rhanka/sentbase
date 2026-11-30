// Interpret only the CEL constructs used in the selected policy tests. Unknown constructs fail the test.
// TypeScript supplies the expression parser. No evaluation of source as JavaScript.
import ts from "typescript";
type Scope = Record<string, any>;
export function evaluate(expression: string, scope: Scope) {
  const source = ts.createSourceFile("fixture.ts", "(" + expression + ")", ts.ScriptTarget.ESNext, true);
  const statement = source.statements[0];
  if (!statement || !ts.isExpressionStatement(statement)) throw Error("Invalid policy expression");
  function value(node: ts.Expression, vars: Scope): any {
    if (ts.isParenthesizedExpression(node)) return value(node.expression, vars);
    if (ts.isIdentifier(node)) return vars[node.text];
    if (ts.isStringLiteral(node)) return node.text;
    if (ts.isNumericLiteral(node)) return Number(node.text);
    if (node.kind === ts.SyntaxKind.TrueKeyword) return true;
    if (node.kind === ts.SyntaxKind.FalseKeyword) return false;
    if (ts.isArrayLiteralExpression(node)) return node.elements.map((e) => value(e, vars));
    if (ts.isPropertyAccessExpression(node)) return value(node.expression, vars)?.[node.name.text];
    if (ts.isPrefixUnaryExpression(node) && node.operator === ts.SyntaxKind.ExclamationToken)
      return !value(node.operand, vars);
    if (ts.isConditionalExpression(node))
      return value(value(node.condition, vars) ? node.whenTrue : node.whenFalse, vars);
    if (ts.isBinaryExpression(node)) {
      const lhs = value(node.left, vars),
        rhs = () => value(node.right, vars);
      switch (node.operatorToken.kind) {
        case ts.SyntaxKind.AmpersandAmpersandToken:
          return lhs && rhs();
        case ts.SyntaxKind.BarBarToken:
          return lhs || rhs();
        case ts.SyntaxKind.EqualsEqualsToken:
          return lhs === rhs();
        case ts.SyntaxKind.ExclamationEqualsToken:
          return lhs !== rhs();
        case ts.SyntaxKind.GreaterThanToken:
          return lhs > rhs();
        case ts.SyntaxKind.PlusToken:
          return lhs + rhs();
        case ts.SyntaxKind.InKeyword: {
          const collection = rhs();
          return Array.isArray(collection) ? collection.includes(lhs) : Object.hasOwn(collection, lhs);
        }
      }
    }
    if (ts.isCallExpression(node)) {
      const [a, b] = node.arguments;
      if (ts.isIdentifier(node.expression) && node.expression.text === "has")
        return value(a!, vars) !== undefined;
      if (ts.isPropertyAccessExpression(node.expression)) {
        const receiver = value(node.expression.expression, vars);
        const predicate = (item: unknown) => value(b!, { ...vars, [(a as ts.Identifier).text]: item });
        switch (node.expression.name.text) {
          case "size":
            return Object.keys(receiver).length;
          case "matches":
            return new RegExp(value(a!, vars).replace("[:space:]", "\\s")).test(receiver);
          case "endsWith":
            return receiver.endsWith(value(a!, vars));
          case "all":
            return receiver.every(predicate);
          case "exists":
            return receiver.some(predicate);
          case "filter":
            return receiver.filter(predicate);
        }
      }
    }
    throw Error("Unmodeled CEL expression " + node.getText(source));
  }
  return value(statement.expression, scope);
}
