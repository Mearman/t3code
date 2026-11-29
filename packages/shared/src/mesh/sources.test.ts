// @effect-diagnostics nodeBuiltinImport:off - The test reads the modules' own source text.
import * as NodeFS from "node:fs";
import * as NodeModule from "node:module";

import { describe, expect, it } from "@effect/vitest";

// The clients run in browsers and Hermes, which have no Node modules, no DOM and, in Hermes, no `crypto` global; and a channel never reaches a cookie jar, so nothing here may keep one. The effect language service flags `node:` imports at typecheck; this also catches bare builtin specifiers ("fs") and `require`, and runs with the tests.
const CLIENT_MODULES = [
  "byteStream.ts",
  "http1.ts",
  "httpClient.ts",
  "webSocket.ts",
  "webSocketClient.ts",
];
const BUILTINS = new Set(NodeModule.builtinModules);
const SPECIFIER = /(?:\bfrom\s*|\bimport\s*\(?\s*|\brequire\s*\(\s*)["']([^"']+)["']/gu;
const FORBIDDEN: ReadonlyArray<readonly [string, RegExp]> = [
  ["a DOM global", /\b(?:window|document|navigator|localStorage|XMLHttpRequest)\b/u],
  ["the platform's fetch or WebSocket", /\bfetch\(|new WebSocket\(/u],
  ["the crypto global", /\bcrypto\b/u],
  ["cookie handling", /cookie/iu],
  ["require", /\brequire\s*\(/u],
];

const nodeImports = (source: string) =>
  [...source.matchAll(SPECIFIER)]
    .map((match) => match[1])
    .filter((specifier) => specifier !== undefined)
    .filter(
      (specifier) => specifier.startsWith("node:") || BUILTINS.has(specifier.split("/")[0] ?? ""),
    );

describe("the mesh client modules", () => {
  it.each(CLIENT_MODULES)("%s uses no platform API and keeps no cookie", (file) => {
    const source = NodeFS.readFileSync(new URL(file, import.meta.url), "utf8");
    expect({
      nodeImports: nodeImports(source),
      forbidden: FORBIDDEN.filter(([, pattern]) => pattern.test(source)).map(([name]) => name),
    }).toEqual({ nodeImports: [], forbidden: [] });
  });

  it("catches a bare builtin specifier as well as a node: one", () => {
    expect(
      nodeImports('import * as fs from "fs";\nimport "node:util";\nimport x from "effect";'),
    ).toEqual(["fs", "node:util"]);
  });
});
