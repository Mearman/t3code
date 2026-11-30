import { defineRule, type ESTree } from "@oxlint/plugins";

import { isMeshKeySource } from "../meshKeySources.ts";

// Test support is a `.testkit` file, written with or without an extension, or anything under a `testkit` or `testUtils` directory.
const TEST_SUPPORT = /\.testkit(?:\.[cm]?[jt]s)?$|(?:^|\/)(?:testkit|testUtils)(?:\/|$)/u;

const literalSpecifier = (node: ESTree.Node | null | undefined): string | undefined => {
  if (node?.type === "Literal") return typeof node.value === "string" ? node.value : undefined;
  if (node?.type === "TemplateLiteral" && node.expressions.length === 0) {
    return node.quasis[0]?.value.raw;
  }
  return undefined;
};

export default defineRule({
  meta: {
    type: "problem",
    docs: {
      description: "Keep test support, with its key generators, out of mesh key code.",
    },
  },
  create(context) {
    if (!isMeshKeySource(context.filename)) return {};
    const check = (source: ESTree.Node | null | undefined) => {
      const specifier = literalSpecifier(source);
      if (source != null && specifier !== undefined && TEST_SUPPORT.test(specifier)) {
        context.report({ node: source, message: `Production code may not import ${specifier}.` });
      }
    };
    return {
      ImportDeclaration: (node) => check(node.source),
      ExportAllDeclaration: (node) => check(node.source),
      ExportNamedDeclaration: (node) => check(node.source),
      ImportExpression: (node) => check(node.source),
      TSImportEqualsDeclaration(node) {
        if (node.moduleReference.type === "TSExternalModuleReference") {
          check(node.moduleReference.expression);
        }
      },
      CallExpression(node) {
        if (node.callee.type === "Identifier" && node.callee.name === "require") {
          check(node.arguments[0]);
        }
      },
    };
  },
});
