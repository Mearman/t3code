import { describe } from "@effect/vitest";

import { createOxlintRuleHarness } from "../test/utils.ts";

const shared = createOxlintRuleHarness("t3code/no-mesh-testkit-import", {
  filename: "packages/shared/src/mesh/Example.ts",
});
const server = createOxlintRuleHarness("t3code/no-mesh-testkit-import", {
  filename: "apps/server/src/mesh/Example.ts",
});
const test = createOxlintRuleHarness("t3code/no-mesh-testkit-import", {
  filename: "apps/server/src/mesh/Example.test.ts",
});
const support = createOxlintRuleHarness("t3code/no-mesh-testkit-import", {
  filename: "apps/server/src/testUtils/example.ts",
});

describe("t3code/no-mesh-testkit-import", () => {
  shared.valid("allows production imports", 'export * from "./frames.ts";');
  test.valid("leaves tests alone", 'import "./keys.testkit.ts";');
  support.valid("leaves test support alone", 'import "../mesh/keys.testkit.ts";');

  shared.invalid("reports a testkit import", 'import "./keys.testkit.ts";');
  shared.invalid(
    "reports an extensionless specifier",
    'import "@t3tools/shared/mesh/keys.testkit";',
  );
  shared.invalid("reports a .js specifier", 'import "./keys.testkit.js";');
  shared.invalid("reports a re-export", 'export * from "./keys.testkit.ts";');
  shared.invalid("reports a named re-export", 'export { keys } from "./keys.testkit.ts";');
  server.invalid(
    "reports a dynamic import",
    'export const load = () => import("./keys.testkit.ts");',
  );
  server.invalid(
    "reports a dynamic import in a template literal",
    "export const load = () => import(`./keys.testkit.ts`);",
  );
  server.invalid(
    "reports a require",
    'declare const require: (name: string) => unknown;\nexport const keys = require("./keys.testkit.ts");',
  );
  server.invalid("reports an import assignment", 'import keys = require("./keys.testkit.ts");');
  server.invalid("reports a testkit directory", 'import "../testkit/keys.ts";');
  server.invalid("reports a testUtils directory", 'import "../testUtils/keys.ts";');
});
