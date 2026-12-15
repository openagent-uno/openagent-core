// A small, bounded interpreter for generated calculations. No eval, dynamic
// imports, prototype lookup, host functions or global object in the language.
import { parse } from "acorn";

const binary = {
  "+": (a, b) => a + b,
  "-": (a, b) => a - b,
  "*": (a, b) => a * b,
  "/": (a, b) => a / b,
  "%": (a, b) => a % b,
  "**": (a, b) => a ** b,
  ">": (a, b) => a > b,
  "<": (a, b) => a < b,
  ">=": (a, b) => a >= b,
  "<=": (a, b) => a <= b,
  "===": (a, b) => a === b,
  "!==": (a, b) => a !== b,
};
const math = new Set([
  "round",
  "abs",
  "min",
  "max",
  "sqrt",
  "pow",
  "floor",
  "ceil",
  "sin",
  "cos",
]);
const allowedKeys = new Set([
  "title",
  "value",
  "x",
  "y",
  "width",
  "height",
  "detail",
  "badge",
]);
function check(ok) {
  if (!ok) throw Error("Unsupported expression");
}
function scalar(x) {
  check(typeof x === "number" && Number.isFinite(x) && Math.abs(x) <= 1e15);
  return x;
}

export function compute(source, input, mini = false) {
  check(typeof source === "string" && source.length <= 4096);
  const values = Object.create(null);
  for (const [key, value] of Object.entries(input)) values[key] = scalar(value);
  const locals = Object.create(null);
  const ast = parse(mini ? source : "return (" + source + ")", {
    ecmaVersion: 2020,
    allowReturnOutsideFunction: true,
  });
  let budget = 512;
  function run(node, depth = 0) {
    check(--budget >= 0 && depth <= 32);
    const read = (n) => run(n, depth + 1);
    switch (node.type) {
      case "Literal":
        if (mini && typeof node.value === "string" && node.value.length <= 200)
          return node.value;
        return scalar(node.value);
      case "Identifier":
        return scalar(
          Object.hasOwn(locals, node.name)
            ? locals[node.name]
            : values[node.name],
        );
      case "MemberExpression":
        check(mini && !node.computed && node.object.name === "values");
        return scalar(values[node.property.name]);
      case "UnaryExpression":
        check(node.operator === "-" || node.operator === "+");
        return scalar(read(node.argument)) * (node.operator === "-" ? -1 : 1);
      case "BinaryExpression": {
        check(Object.hasOwn(binary, node.operator));
        const value = binary[node.operator](
          scalar(read(node.left)),
          scalar(read(node.right)),
        );
        return typeof value === "boolean" ? value : scalar(value);
      }
      case "ConditionalExpression":
        return read(node.test) ? read(node.consequent) : read(node.alternate);
      case "CallExpression":
        check(
          !node.callee.computed &&
            node.callee.object?.name === "Math" &&
            math.has(node.callee.property.name) &&
            node.arguments.length <= 12,
        );
        return scalar(
          Math[node.callee.property.name](
            ...node.arguments.map((arg) => scalar(read(arg))),
          ),
        );
      case "ArrayExpression":
        check(mini && node.elements.length <= 40);
        return node.elements.map(read);
      case "ObjectExpression": {
        check(mini);
        const record = Object.create(null);
        for (const prop of node.properties) {
          check(
            prop.kind === "init" &&
              !prop.computed &&
              allowedKeys.has(prop.key.name),
          );
          record[prop.key.name] = read(prop.value);
        }
        return record;
      }
      default:
        throw Error("Unsupported syntax");
    }
  }
  for (const node of ast.body) {
    if (node.type === "ReturnStatement") {
      const result = run(node.argument);
      if (!mini) return scalar(result);
      check(Array.isArray(result) && result.length > 0);
      for (const item of result) {
        check(typeof item?.title === "string");
        scalar(item.value);
        if (item.x !== undefined || item.y !== undefined) {
          for (const k of ["x", "y", "width", "height"])
            check(scalar(item[k]) >= 0 && item[k] <= 100);
          check(item.x + item.width <= 100 && item.y + item.height <= 100);
        }
      }
      return result;
    }
    check(mini && node.type === "VariableDeclaration" && node.kind === "const");
    for (const decl of node.declarations) {
      check(decl.id.type === "Identifier");
      locals[decl.id.name] = scalar(run(decl.init));
    }
  }
  throw Error("Missing result");
}
