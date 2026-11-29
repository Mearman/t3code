// @effect-diagnostics nodeBuiltinImport:off - The test reads the modules' own source text.
import * as NodeFS from "node:fs";
import * as NodeModule from "node:module";

import { describe, expect, it } from "@effect/vitest";

// The initiator runs in browsers and Hermes, which have no Node modules, no DOM and, in Hermes, no engine crypto global, and every random byte it uses comes from the function the platform passes in. Comments are stripped first, so prose may name what the code must not use.
const INITIATOR_MODULES = ["initiator.ts", "transport.ts", "crypto.ts", "channelWebSocket.ts"];
const BUILTINS = new Set(NodeModule.builtinModules);
const SPECIFIER = /(?:\bfrom\s*|\bimport\s*\(?\s*|\brequire\s*\(\s*)["']([^"']+)["']/gu;
const FORBIDDEN: ReadonlyArray<readonly [string, RegExp]> = [
  ["a DOM global", /\b(?:window|document|navigator|localStorage|XMLHttpRequest)\b/u],
  ["the platform's fetch or WebSocket", /\bfetch\(|new WebSocket\(/u],
  ["a global object", /\bglobalThis\b|\bself\./u],
  ["the Web Crypto global", /(?<![\w.])crypto\s*\.\s*(?:getRandomValues|subtle|randomUUID)\b/u],
  ["noble's own randomness", /\brandom(?:Private|Secret)Key\b|\brandomBytes\b(?=[^;]*@noble)/u],
  ["require", /\brequire\s*\(/u],
];

const withoutComments = (source: string) =>
  source.replace(/\/\*[\s\S]*?\*\//gu, "").replace(/(^|[^:"'])\/\/.*$/gmu, "$1");

const nodeImports = (source: string) =>
  [...source.matchAll(SPECIFIER)]
    .map((match) => match[1])
    .filter((specifier) => specifier !== undefined)
    .filter(
      (specifier) => specifier.startsWith("node:") || BUILTINS.has(specifier.split("/")[0] ?? ""),
    );

const violations = (source: string) => {
  const code = withoutComments(source);
  return {
    nodeImports: nodeImports(code),
    forbidden: FORBIDDEN.filter(([, pattern]) => pattern.test(code)).map(([name]) => name),
  };
};

describe("the mesh initiator's modules", () => {
  it.each(INITIATOR_MODULES)("%s uses no platform API and draws no randomness itself", (file) => {
    const source = NodeFS.readFileSync(new URL(file, import.meta.url), "utf8");
    expect(violations(source)).toEqual({ nodeImports: [], forbidden: [] });
  });

  it("catches each thing it forbids, in code but not in comments", () => {
    expect(
      violations(
        [
          'import * as fs from "fs";',
          'import "node:util";',
          "const scope = globalThis;",
          "const bytes = crypto.getRandomValues(new Uint8Array(32));",
          "const key = x25519.utils.randomPrivateKey();",
          "// globalThis and crypto.getRandomValues in a comment are fine.",
        ].join("\n"),
      ),
    ).toEqual({
      nodeImports: ["fs", "node:util"],
      forbidden: ["a global object", "the Web Crypto global", "noble's own randomness"],
    });
  });
});
