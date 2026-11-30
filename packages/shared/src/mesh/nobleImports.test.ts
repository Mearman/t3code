import { describe, expect, it } from "@effect/vitest";

import { type NobleAllowance, nobleImportViolations } from "./nobleImports.testkit.ts";

const ALLOWED: NobleAllowance = {
  "@noble/curves/ed25519": { x25519: ["getPublicKey", "getSharedSecret"] },
  "@noble/hashes/sha2": { sha256: true },
};
const check = (source: string) => nobleImportViolations(source, ALLOWED);

describe("checking a module's noble imports against an allowance", () => {
  it("passes what the allowance names, used as it allows", () => {
    expect(
      check(
        [
          'import { x25519 } from "@noble/curves/ed25519";',
          'import { sha256 } from "@noble/hashes/sha2";',
          "const key = x25519.getPublicKey(secret);",
          "const shared = x25519",
          "  .getSharedSecret(secret, peer);",
          "const digest = sha256(bytes);",
          '// x25519.utils.randomPrivateKey() in a comment, and import * as n from "@noble/hashes/utils"',
          'const text = "x25519.utils";',
        ].join("\n"),
      ),
    ).toEqual([]);
  });

  it.each([
    ["a namespace import", 'import * as utils from "@noble/hashes/utils";'],
    ["a default import", 'import noble from "@noble/hashes/utils";'],
    ["a side-effect import", 'import "@noble/hashes/utils";'],
    ["a dynamic import", 'const utils = await import("@noble/hashes/utils");'],
    ["a require", 'const utils = require("@noble/hashes/utils");'],
    ["a re-export of everything", 'export * from "@noble/hashes/utils";'],
    ["a named re-export", 'export { randomBytes } from "@noble/hashes/utils";'],
    ["an aliased name", 'import { sha256 as digest } from "@noble/hashes/sha2";'],
    ["a name the allowance does not give", 'import { ed25519 } from "@noble/curves/ed25519";'],
    [
      "a specifier the allowance does not give",
      'import { randomBytes } from "@noble/hashes/utils";',
    ],
    [
      "a curve object's utils",
      'import { x25519 } from "@noble/curves/ed25519";\nconst key = x25519.utils.randomPrivateKey();',
    ],
    [
      "a curve object's utils split across lines",
      'import { x25519 } from "@noble/curves/ed25519";\nconst key = x25519\n  .utils\n  .randomPrivateKey();',
    ],
    [
      "a curve object destructured",
      'import { x25519 } from "@noble/curves/ed25519";\nconst { utils } = x25519;\nconst key = utils.randomPrivateKey();',
    ],
    [
      "a curve object passed on",
      'import { x25519 } from "@noble/curves/ed25519";\nexport const curve = x25519;',
    ],
  ])("rejects %s", (_form, source) => {
    expect(check(source)).not.toEqual([]);
  });
});
