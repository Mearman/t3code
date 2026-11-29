// @effect-diagnostics nodeBuiltinImport:off - The test reads the modules' own source text.
import * as NodeFS from "node:fs";

import { describe, expect, it } from "@effect/vitest";

// The mesh transport runs in browsers, the desktop renderer and Hermes; the platform passes in its WebSocket, clock, storage and random source, so the modules read none of them as globals. Comments are stripped first, so prose may name what the code must not use.
const MESH_MODULES = ["failure.ts", "origins.ts", "transport.ts"];
const FORBIDDEN: ReadonlyArray<readonly [string, RegExp]> = [
  ["a DOM global", /\b(?:window|document|navigator|localStorage|sessionStorage|indexedDB)\b/u],
  ["the platform's fetch or WebSocket", /(?<![\w.])fetch\(|new WebSocket\(/u],
  ["a global object", /\bglobalThis\b|\bself\./u],
  ["the Web Crypto global", /(?<![\w.])crypto\s*\.\s*(?:getRandomValues|subtle|randomUUID)\b/u],
  ["a timer or the wall clock", /\b(?:setTimeout|setInterval|Date\.now|performance\.now)\b/u],
  ["Math.random", /\bMath\.random\b/u],
  ["a Node module", /from\s+["']node:/u],
];

const LIGHT_MODULES = new Set(["effect/Schema", "@t3tools/shared/mesh/origin", "./failure.ts"]);

const withoutComments = (source: string) =>
  source.replace(/\/\*[\s\S]*?\*\//gu, "").replace(/(^|[^:"'])\/\/.*$/gmu, "$1");

const violations = (source: string) => {
  const code = withoutComments(source);
  return FORBIDDEN.filter(([, pattern]) => pattern.test(code)).map(([name]) => name);
};

describe("the mesh transport's modules", () => {
  it.each(MESH_MODULES)("%s reads no platform global", (file) => {
    expect(violations(NodeFS.readFileSync(new URL(file, import.meta.url), "utf8"))).toEqual([]);
  });

  // A client that never names a mesh origin never loads the channel's code: these modules take values only from light modules, and types from anything.
  it.each(["failure.ts", "origins.ts"])("%s loads no channel or crypto code", (file) => {
    const code = withoutComments(NodeFS.readFileSync(new URL(file, import.meta.url), "utf8"));
    const loaded = [...code.matchAll(/^import\s+(?!type\b)[^;]*?from\s+["']([^"']+)["']/gmu)].map(
      (match) => match[1],
    );
    expect(loaded.filter((specifier) => !LIGHT_MODULES.has(specifier ?? ""))).toEqual([]);
  });

  it("catches each thing it forbids, in code but not in comments", () => {
    expect(
      violations(
        [
          "const store = localStorage;",
          "void fetch(url);",
          "const scope = globalThis;",
          "crypto.getRandomValues(bytes);",
          "setTimeout(tick, 10);",
          "Math.random();",
          'import * as fs from "node:fs";',
          "void mesh.fetch(url);",
          "// setInterval and globalThis in a comment are fine.",
        ].join("\n"),
      ),
    ).toEqual([
      "a DOM global",
      "the platform's fetch or WebSocket",
      "a global object",
      "the Web Crypto global",
      "a timer or the wall clock",
      "Math.random",
      "a Node module",
    ]);
  });
});
