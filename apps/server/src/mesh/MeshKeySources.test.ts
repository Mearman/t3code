// @effect-diagnostics nodeBuiltinImport:off - The test reads the server's own source text.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";

// The shared key generators draw noble's own randomness, a convenience for tests; the server draws every mesh key from Node's CSPRNG through the platform's random-bytes function instead.
const TEST_ONLY = /\b(?:generateNoiseKeyPair|generateMeshIdentityKeyPair)\s*\(/u;
const SOURCE_ROOT = NodePath.resolve(import.meta.dirname, "..");

const productionSources = (directory: string): Array<string> =>
  NodeFS.readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = NodePath.join(directory, entry.name);
    if (entry.isDirectory()) return productionSources(path);
    return /\.ts$/u.test(entry.name) && !/\.test\.ts$|\.testkit\.ts$/u.test(entry.name)
      ? [path]
      : [];
  });

describe("the server's mesh keys", () => {
  it("are never drawn with the shared generators that use noble's own randomness", () => {
    const callers = productionSources(SOURCE_ROOT)
      .filter((path) => TEST_ONLY.test(NodeFS.readFileSync(path, "utf8")))
      .map((path) => NodePath.relative(SOURCE_ROOT, path));
    expect(callers).toEqual([]);
  });

  it("matches a call to either generator and not the explicit constructor", () => {
    expect([
      TEST_ONLY.test("const key = generateNoiseKeyPair();"),
      TEST_ONLY.test("const id = generateMeshIdentityKeyPair ();"),
      TEST_ONLY.test("const key = noiseKeyPairFromPrivateKey(bytes);"),
    ]).toEqual([true, true, false]);
  });
});
