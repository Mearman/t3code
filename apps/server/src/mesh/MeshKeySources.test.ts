// @effect-diagnostics nodeBuiltinImport:off - The test reads the server's own source text.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { nobleImportViolations } from "@t3tools/shared/mesh/nobleImports.testkit";
import { describe, expect, it } from "@effect/vitest";

// The server takes nothing from noble: every mesh key it makes or draws comes from Node's CSPRNG through the platform's random-bytes function, and its cryptography goes through the shared primitives. No production module imports a testkit, where the key generators kept for tests live.
const SOURCE_ROOT = NodePath.resolve(import.meta.dirname, "..");

const productionSources = (directory: string): Array<string> =>
  NodeFS.readdirSync(directory, { withFileTypes: true }).flatMap((entry) => {
    const path = NodePath.join(directory, entry.name);
    // Test support lives in testkit and testUtils directories as well as in testkit files.
    if (entry.isDirectory()) {
      return entry.name === "testkit" || entry.name === "testUtils" ? [] : productionSources(path);
    }
    return /\.ts$/u.test(entry.name) && !/\.test\.ts$|\.testkit\.ts$/u.test(entry.name)
      ? [path]
      : [];
  });

const SOURCES = productionSources(SOURCE_ROOT).map((path) => ({
  file: NodePath.relative(SOURCE_ROOT, path),
  text: NodeFS.readFileSync(path, "utf8"),
}));

describe("the server's production code", () => {
  it("is read in full, the mesh key modules among it and no test", () => {
    const files = SOURCES.map(({ file }) => file);
    expect({
      channelKey: files.includes(NodePath.join("mesh", "MeshChannelKey.ts")),
      identity: files.includes(NodePath.join("mesh", "MeshIdentity.ts")),
      tests: files.filter((file) =>
        /\.test\.ts$|\.testkit\.ts$|(?:^|[/\\])(?:testkit|testUtils)[/\\]/u.test(file),
      ),
    }).toEqual({ channelKey: true, identity: true, tests: [] });
  });

  it("takes nothing from noble", () => {
    expect(
      SOURCES.flatMap(({ file, text }) =>
        nobleImportViolations(text, {}).map((violation) => `${file}: ${violation}`),
      ),
    ).toEqual([]);
  });

  it("imports no testkit", () => {
    expect(
      SOURCES.filter(({ text }) => /from\s*["'][^"']*\.testkit(?:\.ts)?["']/u.test(text)).map(
        ({ file }) => file,
      ),
    ).toEqual([]);
  });
});
