import { describe, expect, it } from "@effect/vitest";

import { nobleRandomDraws } from "./nobleRandomness.testkit.ts";

const draws = (source: string) =>
  nobleRandomDraws(source).map(({ draw, inside }) => `${inside}: ${draw}`);

describe("finding noble's own randomness in a module's source", () => {
  it.each([
    [
      "a generator called by name",
      'import { generateNoiseKeyPair } from "./noise.ts";\nfunction make() {\n  return generateNoiseKeyPair();\n}',
      ["make: generateNoiseKeyPair"],
    ],
    [
      "a generator imported under another name",
      'import { generateNoiseKeyPair as fresh } from "@t3tools/shared/mesh/noise";\nexport function make() {\n  return fresh();\n}',
      ["make: fresh"],
    ],
    [
      "a curve's own key through its utils",
      'import { x25519 } from "@noble/curves/ed25519";\nconst key = x25519.utils.randomPrivateKey();',
      ["module scope: x25519.utils.randomPrivateKey"],
    ],
    [
      "noble's random bytes imported by name, aliased",
      'import { randomBytes as bytes } from "@noble/hashes/utils";\nfunction draw() {\n  return bytes(32);\n}',
      ["draw: bytes"],
    ],
    [
      "noble's random bytes through a namespace",
      'import * as utils from "@noble/hashes/utils";\nfunction draw() {\n  return utils.randomBytes(32);\n}',
      ["draw: utils.randomBytes"],
    ],
  ])("finds %s", (_name, source, expected) => {
    expect(draws(source)).toEqual(expected);
  });

  it("finds nothing in the platform's function, a declaration, a comment or a string", () => {
    const source = [
      'import { x25519 } from "@noble/curves/ed25519";',
      "export function generateNoiseKeyPair() {",
      "  // x25519.utils.randomPrivateKey() in a comment",
      '  const text = "randomBytes(32)";',
      "  return crypto.randomBytes(32);",
      "}",
      "const shared = x25519.getSharedSecret(a, b);",
    ].join("\n");
    expect(draws(source)).toEqual([]);
  });
});
