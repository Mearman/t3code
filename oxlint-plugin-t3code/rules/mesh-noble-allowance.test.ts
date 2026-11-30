import { describe } from "@effect/vitest";

import { createOxlintRuleHarness } from "../test/utils.ts";

const crypto = createOxlintRuleHarness("t3code/mesh-noble-allowance", {
  filename: "packages/shared/src/mesh/crypto.ts",
});
const unlisted = createOxlintRuleHarness("t3code/mesh-noble-allowance", {
  filename: "packages/shared/src/mesh/frames.ts",
});
const server = createOxlintRuleHarness("t3code/mesh-noble-allowance", {
  filename: "apps/server/src/mesh/Example.ts",
});
const loader = createOxlintRuleHarness("t3code/mesh-noble-allowance", {
  filename: "apps/server/src/workflows/WorkflowRuntime.ts",
});
const testkit = createOxlintRuleHarness("t3code/mesh-noble-allowance", {
  filename: "packages/shared/src/mesh/keys.testkit.ts",
});
const elsewhere = createOxlintRuleHarness("t3code/mesh-noble-allowance", {
  filename: "packages/shared/src/Example.ts",
});

const CURVE = 'import { x25519 } from "@noble/curves/ed25519";';

describe("t3code/mesh-noble-allowance", () => {
  crypto.valid(
    "allows what the allowance names, used as it allows",
    `${CURVE}
     import { sha256 } from "@noble/hashes/sha2";
     export const key = (secret: Uint8Array) => x25519.getPublicKey(secret);
     export const shared = (secret: Uint8Array, peer: Uint8Array) => x25519
       .getSharedSecret(secret, peer);
     export const digest = sha256;
     // x25519.utils.randomPrivateKey() in a comment, and import * as n from "@noble/hashes/utils"
     export const text = "x25519.utils";
     export const lazy = () => import("./frames.ts");`,
  );
  crypto.valid(
    "leaves a shadowing binding of the same name alone",
    `${CURVE}
     export const key = (secret: Uint8Array) => x25519.getPublicKey(secret);
     export const other = (x25519: { utils: unknown }) => x25519.utils;`,
  );
  loader.valid(
    "allows a computed dynamic import where a module is loaded by URL",
    "export const load = (url: string) => import(url);",
  );
  loader.invalid(
    "still reports noble where computed imports are allowed",
    'export const load = () => import("@noble/hashes/sha2");',
  );
  testkit.valid("leaves test support alone", 'import * as utils from "@noble/hashes/utils";');
  elsewhere.valid("leaves other code alone", 'import * as utils from "@noble/hashes/utils";');

  crypto.invalid("reports a namespace import", 'import * as sha from "@noble/hashes/sha2";');
  crypto.invalid("reports a default import", 'import sha from "@noble/hashes/sha2";');
  crypto.invalid(
    "reports a default import combined with a namespace import",
    'import sha, * as all from "@noble/hashes/sha2";',
  );
  crypto.invalid(
    "reports a default import combined with a named one",
    'import sha, { sha256 } from "@noble/hashes/sha2";',
  );
  crypto.invalid("reports a side-effect import", 'import "@noble/hashes/sha2";');
  crypto.invalid("reports an empty import", 'import {} from "@noble/hashes/sha2";');
  crypto.invalid(
    "reports a dynamic import",
    'export const load = () => import("@noble/hashes/sha2");',
  );
  crypto.invalid(
    "reports a dynamic import through a variable",
    `const name = "@noble/hashes/utils";
     export const load = () => import(name);`,
  );
  crypto.invalid(
    "reports any dynamic import of a computed specifier",
    "export const load = (name: string) => import(name);",
  );
  crypto.invalid(
    "reports a dynamic import built from a template",
    "export const load = (name: string) => import(`@noble/hashes/${name}`);",
  );
  crypto.invalid(
    "reports a specifier kept in a template",
    "export const name = `@noble/hashes/utils`;",
  );
  crypto.invalid(
    "reports a require",
    'declare const require: (name: string) => unknown;\nexport const utils = require("@noble/hashes/utils");',
  );
  crypto.invalid("reports a re-export of everything", 'export * from "@noble/hashes/sha2";');
  crypto.invalid("reports a named re-export", 'export { sha256 } from "@noble/hashes/sha2";');
  crypto.invalid(
    "reports a path into the installed package",
    'import { sha256 } from "../../node_modules/@noble/hashes/sha2";',
  );
  crypto.invalid(
    "reports an aliased name",
    'import { sha256 as digest } from "@noble/hashes/sha2";',
  );
  crypto.invalid(
    "reports a name the allowance does not give",
    'import { sha512 } from "@noble/hashes/sha2";',
  );
  crypto.invalid(
    "reports a name only an object's prototype has",
    'import { constructor } from "@noble/hashes/sha2";',
  );
  crypto.invalid(
    "reports a specifier the allowance does not give",
    'import { randomBytes } from "@noble/hashes/utils";',
  );
  unlisted.invalid("reports noble in a module with no allowance", CURVE);
  server.invalid("reports noble in the server", 'import { sha256 } from "@noble/hashes/sha2";');
  crypto.invalid(
    "reads an import that follows comment markers inside strings",
    `export const open = "/*";
     import { randomBytes } from "@noble/hashes/utils";
     export const close = "*/";`,
  );
  crypto.invalid(
    "reads a use inside a template interpolation",
    `${CURVE}
     export const key = () => \`\${x25519.utils.randomPrivateKey()}\`;`,
  );
  crypto.invalid(
    "reads a use after a regular expression holding a quote",
    `${CURVE}
     export const quote = /"/;
     export const key = () => x25519.utils.randomPrivateKey();
     export const other = '"';`,
  );
  crypto.invalid(
    "reports a curve object's utils",
    `${CURVE}\nexport const key = () => x25519.utils.randomPrivateKey();`,
  );
  crypto.invalid(
    "reports a computed member, even one naming a variable like an allowed member",
    `${CURVE}\nexport const call = (getPublicKey: "utils") => x25519[getPublicKey]();`,
  );
  crypto.invalid(
    "reports a call to a member the allowance does not list",
    `${CURVE}\nexport const key = () => x25519.keygen();`,
  );
  crypto.invalid(
    "reports an allowed member taken without calling it",
    `${CURVE}\nexport const derive = x25519.getPublicKey;`,
  );
  crypto.invalid(
    "reports an allowed member passed to a call",
    `${CURVE}\ndeclare const run: (f: unknown) => void;\nrun(x25519.getPublicKey);`,
  );
  crypto.invalid(
    "reports a curve object destructured",
    `${CURVE}\nconst { utils } = x25519;\nexport const key = () => utils.randomPrivateKey();`,
  );
  crypto.invalid("reports a curve object passed on", `${CURVE}\nexport const curve = x25519;`);
  crypto.invalid("reports a curve object exported", `${CURVE}\nexport { x25519 };`);
  crypto.invalid(
    "reports a curve object as the default export",
    `${CURVE}\nexport default x25519;`,
  );
});
