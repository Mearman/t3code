/**
 * Where a module draws randomness that is not the platform's function: a call to anything a `@noble/*` module exports under a name starting `random` (imported by name, aliased or not, or reached through a namespace or a `.utils` object), or to either shared key generator kept for tests (`generateNoiseKeyPair`, `generateMeshIdentityKeyPair`), aliased or not. Each draw is reported with the top-level function it falls in, or "module scope". Comments and string contents are ignored, so prose may name them.
 */
export function nobleRandomDraws(
  source: string,
): Array<{ readonly draw: string; readonly inside: string }> {
  const code = withoutComments(source);
  const imports = [...code.matchAll(IMPORT)].flatMap(([, names, namespace, from]) =>
    from === undefined ? [] : [{ names, namespace, from }],
  );
  const fromNoble = imports.filter((entry) => entry.from.startsWith("@noble/"));
  const drawers = new Set<string>();
  const nobleBindings = new Set<string>();
  for (const entry of imports) {
    // A namespace or default import names no bindings; namespaces are handled below.
    if (entry.names === undefined) continue;
    for (const binding of entry.names.split(",")) {
      const [imported, local] = binding
        .replace(/^\s*type\s+/u, "")
        .split(/\s+as\s+/u)
        .map((part) => part.trim());
      if (imported === undefined || imported === "") continue;
      const name = local ?? imported;
      if (entry.from.startsWith("@noble/")) {
        nobleBindings.add(name);
        if (imported.startsWith("random")) drawers.add(name);
      }
      if (GENERATORS.has(imported)) drawers.add(name);
    }
  }
  for (const entry of fromNoble) {
    if (entry.namespace !== undefined) nobleBindings.add(entry.namespace);
  }
  const bare = withoutStrings(code).split("\n");
  const draws: Array<{ readonly draw: string; readonly inside: string }> = [];
  for (const [index, line] of bare.entries()) {
    for (const [, path] of line.matchAll(CALL)) {
      if (path === undefined) continue;
      const parts = path.split(".");
      const [head] = parts;
      const last = parts.at(-1);
      const local = GENERATORS.has(path) || (parts.length === 1 && drawers.has(path));
      const throughNoble =
        parts.length > 1 &&
        head !== undefined &&
        nobleBindings.has(head) &&
        last?.startsWith("random") === true;
      if (local || throughNoble) {
        draws.push({ draw: path, inside: enclosingFunction(bare, index) });
      }
    }
  }
  return draws;
}

const GENERATORS = new Set(["generateNoiseKeyPair", "generateMeshIdentityKeyPair"]);
const IMPORT =
  /\bimport\s+(?:type\s+)?(?:\{([^}]*)\}|\*\s+as\s+(\w+)|\w+)\s+from\s+["']([^"']+)["']/gu;
// A call, not a declaration: `function name(` declares.
const CALL = /(?<![\w.]|function\s)([A-Za-z_$][\w$]*(?:\.[A-Za-z_$][\w$]*)*)\s*\(/gu;

const withoutComments = (source: string) =>
  source.replace(/\/\*[\s\S]*?\*\//gu, "").replace(/(^|[^:"'])\/\/.*$/gmu, "$1");
const withoutStrings = (code: string) =>
  code.replace(/"(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*'|`(?:[^`\\]|\\.)*`/gu, '""');

const enclosingFunction = (lines: ReadonlyArray<string>, index: number) => {
  for (const line of lines.slice(0, index + 1).reverse()) {
    const name = /^(?:export )?function (\w+)/u.exec(line)?.[1];
    if (name !== undefined) return name;
    if (line === "}") break;
  }
  return "module scope";
};
