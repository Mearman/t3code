// @effect-diagnostics nodeBuiltinImport:off - The test reads the modules' own source text.
import * as NodeFS from "node:fs";

import { describe, expect, it } from "@effect/vitest";

import { type NobleAllowance, nobleImportViolations } from "./nobleImports.testkit.ts";

// What each shared mesh module may take from noble, and nothing else: no module draws noble's own randomness, so every key comes from the platform's random-bytes function, and the curve objects may be called only for the operations named here. The key generators kept for tests live in `keys.testkit.ts`, which no production module imports.
const ALLOWANCES: Readonly<Record<string, NobleAllowance>> = {
  "crypto.ts": {
    "@noble/ciphers/chacha": { chacha20poly1305: true },
    "@noble/curves/ed25519": {
      ed25519: ["verify"],
      x25519: ["getPublicKey", "getSharedSecret"],
    },
    "@noble/hashes/hkdf": { expand: true, extract: true },
    "@noble/hashes/sha2": { sha256: true },
  },
  "identity.ts": {
    "@noble/curves/ed25519": { ed25519: ["getPublicKey", "sign", "verify"] },
    "@noble/hashes/sha2": { sha256: true },
  },
  "webSocket.ts": { "@noble/hashes/legacy": { sha1: true } },
};

const DIRECTORY = new URL("./", import.meta.url);
const PRODUCTION = NodeFS.readdirSync(DIRECTORY).filter(
  (file) => file.endsWith(".ts") && !/\.test\.ts$|\.testkit\.ts$/u.test(file),
);
const read = (file: string) => NodeFS.readFileSync(new URL(file, DIRECTORY), "utf8");

describe("every shared mesh module", () => {
  it("is checked, the modules allowed noble among them", () => {
    expect(PRODUCTION).toEqual(expect.arrayContaining(Object.keys(ALLOWANCES)));
  });

  it.each(PRODUCTION)("%s takes from noble only what its allowance names", (file) => {
    expect(nobleImportViolations(read(file), ALLOWANCES[file] ?? {})).toEqual([]);
  });

  it.each(PRODUCTION)("%s imports no testkit", (file) => {
    expect(read(file).match(/from\s*["'][^"']*\.testkit(?:\.ts)?["']/gu)).toBeNull();
  });
});
