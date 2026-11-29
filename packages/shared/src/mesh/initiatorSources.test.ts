// @effect-diagnostics nodeBuiltinImport:off - The test reads the modules' own source text.
import * as NodeFS from "node:fs";
import * as NodeModule from "node:module";

import { describe, expect, it } from "@effect/vitest";

import { nobleRandomDraws } from "./nobleRandomness.testkit.ts";

// The initiator runs in browsers and Hermes, which have no Node modules, no DOM and, in Hermes, no engine crypto global, so nothing it imports, however indirectly, may use them. Every key either side of the channel draws comes from the function the platform passes in; only the two key generators kept for tests draw noble's own. Comments and string contents are stripped first, so prose and protocol names may mention what the code must not use.
const ENTRY_MODULES = [
  "initiator.ts",
  "channelWebSocket.ts",
  "transport.ts",
  "crypto.ts",
  "streamRoom.ts",
];
const BUILTINS = new Set(NodeModule.builtinModules);
const SPECIFIER = /(?:\bfrom\s*|\bimport\s*\(?\s*|\brequire\s*\(\s*)["']([^"']+)["']/gu;
const PLATFORM: ReadonlyArray<readonly [string, RegExp]> = [
  ["a DOM global", /\b(?:window|document|navigator|localStorage|XMLHttpRequest)\b/u],
  ["the platform's fetch or WebSocket", /\bfetch\(|new WebSocket\(/u],
  ["a global object", /\bglobalThis\b|\bself\./u],
  ["the Web Crypto global", /(?<![\w.])crypto\s*\.\s*(?:getRandomValues|subtle|randomUUID)\b/u],
  ["require", /\brequire\s*\(/u],
];

const withoutComments = (source: string) =>
  source.replace(/\/\*[\s\S]*?\*\//gu, "").replace(/(^|[^:"'])\/\/.*$/gmu, "$1");
const withoutStrings = (code: string) =>
  code.replace(/"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*'|`(?:[^`\\]|\\.)*`/gu, '""');

const specifiers = (code: string) =>
  [...code.matchAll(SPECIFIER)].flatMap((match) => (match[1] === undefined ? [] : [match[1]]));

const nodeImports = (code: string) =>
  specifiers(code).filter(
    (specifier) => specifier.startsWith("node:") || BUILTINS.has(specifier.split("/")[0] ?? ""),
  );

const read = (file: string) => NodeFS.readFileSync(new URL(file, import.meta.url), "utf8");

/** Every module in this directory the entries reach through relative imports, entries first. */
function importGraph(entries: ReadonlyArray<string>, readModule = read): Array<string> {
  const seen = new Set<string>();
  const visit = (file: string) => {
    if (seen.has(file)) return;
    seen.add(file);
    for (const specifier of specifiers(withoutComments(readModule(file)))) {
      if (specifier.startsWith("./")) visit(specifier.slice(2));
    }
  };
  for (const entry of entries) visit(entry);
  return [...seen];
}

const violations = (source: string, checks: ReadonlyArray<readonly [string, RegExp]>) => {
  const code = withoutComments(source);
  const bare = withoutStrings(code);
  return {
    nodeImports: nodeImports(code),
    forbidden: checks.filter(([, pattern]) => pattern.test(bare)).map(([name]) => name),
  };
};

const GRAPH = importGraph(ENTRY_MODULES);

describe("the mesh initiator's import graph", () => {
  it("reaches the channel, the handshake and the primitives under them", () => {
    expect(GRAPH).toEqual(
      expect.arrayContaining(["channel.ts", "mux.ts", "noise.ts", "noiseCore.ts", "identity.ts"]),
    );
  });

  it.each(GRAPH)("%s uses no platform API", (file) => {
    expect(violations(read(file), PLATFORM)).toEqual({ nodeImports: [], forbidden: [] });
  });

  it("draws noble's own randomness only in the test conveniences that make keys", () => {
    // Every key the channel draws on either side comes from the platform's function; the two generators are for tests, and the server's own check keeps production code off them.
    const drawers = GRAPH.flatMap((file) =>
      nobleRandomDraws(read(file)).map(({ inside }) => `${file}: ${inside}`),
    );
    expect([...new Set(drawers)].toSorted()).toEqual([
      "identity.ts: generateMeshIdentityKeyPair",
      "noiseCore.ts: generateNoiseKeyPair",
    ]);
  });

  it("follows relative imports through every module, once each", () => {
    const sources: Record<string, string> = {
      "a.ts": 'import { b } from "./b.ts";\nimport "effect";',
      "b.ts": 'import { c } from "./c.ts";\nimport { a } from "./a.ts";',
      "c.ts": '// import { d } from "./d.ts";\nexport const c = 1;',
    };
    expect(importGraph(["a.ts"], (file) => sources[file] ?? "")).toEqual(["a.ts", "b.ts", "c.ts"]);
  });

  it("catches each thing it forbids, in code but not in comments or strings", () => {
    expect(
      violations(
        [
          'import * as fs from "fs";',
          'import "node:util";',
          "const scope = globalThis;",
          "const bytes = crypto.getRandomValues(new Uint8Array(32));",
          'const frame = "window";',
          "// globalThis and crypto.getRandomValues in a comment are fine.",
        ].join("\n"),
        PLATFORM,
      ),
    ).toEqual({
      nodeImports: ["fs", "node:util"],
      forbidden: ["a global object", "the Web Crypto global"],
    });
  });
});
