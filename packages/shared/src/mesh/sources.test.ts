// @effect-diagnostics nodeBuiltinImport:off - The test reads the modules' own source text.
import * as NodeFS from "node:fs";

import { describe, expect, it } from "@effect/vitest";

// The clients run in browsers and Hermes, which have no Node modules, no DOM and, in Hermes, no
// `crypto` global; and a channel never reaches a cookie jar, so nothing here may keep one.
const CLIENT_MODULES = [
  "byteStream.ts",
  "http1.ts",
  "httpClient.ts",
  "webSocket.ts",
  "webSocketClient.ts",
];
const FORBIDDEN: ReadonlyArray<readonly [string, RegExp]> = [
  ["a Node import", /(?:from|import)\s*["']node:|\bimport\(\s*["']node:|\brequire\(/u],
  ["a DOM global", /\b(?:window|document|navigator|localStorage|XMLHttpRequest)\b/u],
  ["the platform's fetch or WebSocket", /\bfetch\(|new WebSocket\(/u],
  ["the crypto global", /\bcrypto\b/u],
  ["cookie handling", /cookie/iu],
];

describe("the mesh client modules", () => {
  it.each(CLIENT_MODULES)("%s uses no platform API and keeps no cookie", (file) => {
    const source = NodeFS.readFileSync(new URL(file, import.meta.url), "utf8");
    expect(FORBIDDEN.filter(([, pattern]) => pattern.test(source)).map(([name]) => name)).toEqual(
      [],
    );
  });
});
