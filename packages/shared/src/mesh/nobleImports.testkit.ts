/**
 * What a module may take from `@noble/*`: for each module specifier, the names it may import, each either any use (`true`) or the only members it may call on it (a curve object, whose `utils` would otherwise give noble's own randomness).
 */
export type NobleAllowance = Readonly<
  Record<string, Readonly<Record<string, true | ReadonlyArray<string>>>>
>;

/**
 * Every way `source` reaches `@noble/*` beyond `allowed`, so a check against an allowance is complete by construction: a namespace, default, side-effect, dynamic or `require` import, a re-export, an aliased name, a name or specifier not allowed, and any use of a member-restricted name other than a call to one of its members (a bare reference, destructuring, `.utils`). Comments and string contents are ignored, except that import specifiers are read.
 */
export function nobleImportViolations(source: string, allowed: NobleAllowance): Array<string> {
  const code = withoutComments(source);
  const violations: Array<string> = [];
  for (const [form, pattern] of FORBIDDEN_FORMS) {
    for (const match of code.matchAll(pattern)) violations.push(`${form}: ${match[0].trim()}`);
  }
  const restricted: Array<readonly [string, ReadonlyArray<string>]> = [];
  for (const [, names, from] of code.matchAll(NAMED_IMPORT)) {
    if (names === undefined || from === undefined || !from.startsWith("@noble/")) continue;
    const allowedNames = allowed[from];
    if (allowedNames === undefined) {
      violations.push(`specifier not allowed: ${from}`);
      continue;
    }
    for (const binding of names.split(",").map((part) => part.trim())) {
      if (binding === "") continue;
      if (/\bas\b/u.test(binding)) {
        violations.push(`aliased: ${binding} from ${from}`);
        continue;
      }
      const use = allowedNames[binding];
      if (use === undefined) violations.push(`name not allowed: ${binding} from ${from}`);
      else if (use !== true) restricted.push([binding, use]);
    }
  }
  const bare = withoutStrings(withoutImports(code));
  for (const [name, members] of restricted) {
    for (const match of bare.matchAll(
      new RegExp(`(?<![\\w$.])${name}(?![\\w$])(\\s*\\.\\s*(\\w+)\\s*\\()?`, "gu"),
    )) {
      const member = match[2];
      if (member === undefined || !members.includes(member)) {
        violations.push(`use not allowed: ${match[0].replace(/\s+/gu, "")} on ${name}`);
      }
    }
  }
  return violations;
}

const NAMED_IMPORT = /\bimport\s+(?:type\s+)?\{([^}]*)\}\s*from\s*["']([^"']+)["']/gu;
const FORBIDDEN_FORMS: ReadonlyArray<readonly [string, RegExp]> = [
  ["namespace import", /\bimport\s+(?:type\s+)?\*\s*as\s+\w+\s*from\s*["']@noble\/[^"']*["']/gu],
  [
    "default import",
    /\bimport\s+(?:type\s+)?[A-Za-z_$][\w$]*\s*(?:,\s*\{[^}]*\})?\s*from\s*["']@noble\/[^"']*["']/gu,
  ],
  ["side-effect import", /\bimport\s*["']@noble\/[^"']*["']/gu],
  ["dynamic import", /\bimport\s*\(\s*["'`]@noble\//gu],
  ["require", /\brequire\s*\(\s*["'`]@noble\//gu],
  [
    "re-export",
    /\bexport\s+(?:type\s+)?(?:\*|\{[^}]*\}|\*\s*as\s+\w+)\s*from\s*["']@noble\/[^"']*["']/gu,
  ],
];

const withoutComments = (source: string) =>
  source.replace(/\/\*[\s\S]*?\*\//gu, "").replace(/(^|[^:"'])\/\/.*$/gmu, "$1");
const withoutImports = (code: string) =>
  code.replace(/\bimport\s+(?:type\s+)?\{[^}]*\}\s*from\s*["'][^"']+["'];?/gu, "");
const withoutStrings = (code: string) =>
  code.replace(/"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*'|`(?:[^`\\]|\\.)*`/gu, '""');
