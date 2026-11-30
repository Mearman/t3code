import { defineRule, type ESTree } from "@oxlint/plugins";

import { isMeshKeySource } from "../meshKeySources.ts";

/** For each noble specifier, the names a module may import, each either for any use (`true`) or only to call the listed members on it. */
type Allowance = Readonly<Record<string, Readonly<Record<string, true | ReadonlyArray<string>>>>>;

// No module draws noble's own randomness, so every key comes from the platform's random-bytes function, and a curve object, whose `utils` would draw it, may be called only for the operations named here. A module with no entry, every server module among them, takes nothing from noble.
const ALLOWANCES: Readonly<Record<string, Allowance>> = {
  "packages/shared/src/mesh/crypto.ts": {
    "@noble/ciphers/chacha": { chacha20poly1305: true },
    "@noble/curves/ed25519": {
      ed25519: ["verify"],
      x25519: ["getPublicKey", "getSharedSecret"],
    },
    "@noble/hashes/hkdf": { expand: true, extract: true },
    "@noble/hashes/sha2": { sha256: true },
  },
  "packages/shared/src/mesh/identity.ts": {
    "@noble/curves/ed25519": { ed25519: ["getPublicKey", "sign", "verify"] },
    "@noble/hashes/sha2": { sha256: true },
  },
  "packages/shared/src/mesh/webSocket.ts": { "@noble/hashes/legacy": { sha1: true } },
};

// Modules whose dynamic import takes a specifier computed at run time: each loads a file it names by URL, which no literal can.
const COMPUTED_IMPORTS: ReadonlyArray<string> = ["apps/server/src/workflows/WorkflowRuntime.ts"];

const isModule = (filename: string, module: string) => {
  const path = filename.replaceAll("\\", "/");
  return path === module || path.endsWith(`/${module}`);
};

const allowanceFor = (filename: string): Allowance =>
  Object.entries(ALLOWANCES).find(([module]) => isModule(filename, module))?.[1] ?? {};

const isNoble = (specifier: string) => /(?:^|\/)@noble\//u.test(specifier);

export default defineRule({
  meta: {
    type: "problem",
    docs: {
      description:
        "Let mesh key code take from @noble only the names, and call on them only the members, its allowance lists.",
    },
  },
  create(context) {
    if (!isMeshKeySource(context.filename)) return {};
    const allowance = allowanceFor(context.filename);
    const computedImports = COMPUTED_IMPORTS.some((module) => isModule(context.filename, module));
    // The sources of the import declarations checked below; any other mention of a noble specifier is a way round them.
    const declared = new Set<number>();

    const report = (node: ESTree.Node, message: string) => context.report({ node, message });

    const checkUses = (specifier: ESTree.ImportSpecifier, members: ReadonlyArray<string>) => {
      for (const variable of context.sourceCode.getDeclaredVariables(specifier)) {
        for (const { identifier } of variable.references) {
          const member = identifier.parent;
          const called =
            member?.type === "MemberExpression" &&
            member.object.start === identifier.start &&
            !member.computed &&
            member.property.type === "Identifier" &&
            members.includes(member.property.name) &&
            member.parent?.type === "CallExpression" &&
            member.parent.callee.start === member.start;
          if (!called) {
            report(
              identifier,
              `${variable.name} may only be used to call ${members.join(", ")} on it.`,
            );
          }
        }
      }
    };

    return {
      ImportDeclaration(node) {
        const source = node.source.value;
        if (!isNoble(source)) return;
        declared.add(node.source.start);
        const names = allowance[source];
        if (names === undefined) {
          report(node, `This module's noble allowance does not give ${source}.`);
          return;
        }
        if (node.specifiers.length === 0) {
          report(node, `Import the allowed names from ${source}, not the module for its effects.`);
        }
        for (const specifier of node.specifiers) {
          if (specifier.type !== "ImportSpecifier") {
            report(specifier, `Import named bindings from ${source}, not the whole module.`);
            continue;
          }
          const { imported, local } = specifier;
          const name = imported.type === "Identifier" ? imported.name : imported.value;
          if (name !== local.name) {
            report(specifier, `Import ${name} from ${source} under its own name.`);
            continue;
          }
          const use = Object.hasOwn(names, name) ? names[name] : undefined;
          if (use === undefined) {
            report(
              specifier,
              `This module's noble allowance does not give ${name} from ${source}.`,
            );
          } else if (use !== true) {
            checkUses(specifier, use);
          }
        }
      },
      // Import declarations are visited before the literals inside them, so what is left is a re-export, a dynamic import, a require, a type import or a specifier kept in a value.
      Literal(node) {
        if (typeof node.value !== "string" || !isNoble(node.value)) return;
        if (declared.has(node.start)) return;
        report(node, "Reach noble only through a named import declaration.");
      },
      TemplateElement(node) {
        if (isNoble(node.value.raw)) {
          report(node, "Reach noble only through a named import declaration.");
        }
      },
      ImportExpression(node) {
        if (computedImports) return;
        const { source } = node;
        if (source.type === "Literal" && typeof source.value === "string") return;
        if (source.type === "TemplateLiteral" && source.expressions.length === 0) return;
        report(
          node,
          "Name the module of a dynamic import in a literal, so this check can read it.",
        );
      },
    };
  },
});
