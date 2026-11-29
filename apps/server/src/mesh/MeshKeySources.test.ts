// @effect-diagnostics nodeBuiltinImport:off - The test reads the server's own source text.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { nobleRandomDraws } from "@t3tools/shared/mesh/nobleRandomness.testkit";
import { describe, expect, it } from "@effect/vitest";

// The server draws every mesh key from Node's CSPRNG through the platform's random-bytes function, never noble's own source, directly or through the shared generators kept for tests.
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
  it("are never drawn from noble's own randomness", () => {
    const draws = productionSources(SOURCE_ROOT).flatMap((path) =>
      nobleRandomDraws(NodeFS.readFileSync(path, "utf8")).map(
        ({ draw, inside }) => `${NodePath.relative(SOURCE_ROOT, path)}: ${inside}: ${draw}`,
      ),
    );
    expect(draws).toEqual([]);
  });

  it("reads every production source under the server's own tree, and no test", () => {
    const files = productionSources(SOURCE_ROOT).map((path) =>
      NodePath.relative(SOURCE_ROOT, path),
    );
    expect({
      channelKey: files.includes(NodePath.join("mesh", "MeshChannelKey.ts")),
      identity: files.includes(NodePath.join("mesh", "MeshIdentity.ts")),
      tests: files.filter((file) => /\.test\.ts$|\.testkit\.ts$/u.test(file)),
    }).toEqual({ channelKey: true, identity: true, tests: [] });
  });
});
