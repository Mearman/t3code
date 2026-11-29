// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { fromYaml } from "@t3tools/shared/schemaYaml";
import * as Schema from "effect/Schema";
import { expect, it } from "vite-plus/test";

const WORKFLOWS = NodePath.join(import.meta.dirname, "../.github/workflows");

const read = (name: string) => NodeFS.readFileSync(NodePath.join(WORKFLOWS, name), "utf8");

const Step = Schema.Struct({
  name: Schema.optional(Schema.String),
  uses: Schema.optional(Schema.String),
  if: Schema.optional(Schema.String),
  run: Schema.optional(Schema.String),
  with: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
});
const Job = Schema.Struct({
  env: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
  steps: Schema.Array(Step),
});
const { jobs } = Schema.decodeSync(
  fromYaml(Schema.Struct({ jobs: Schema.Struct({ build: Job, sign: Job }) })),
)(read("mearcode-android.yml"));

const { steps } = jobs.build;
const cacheSteps = (action: "restore" | "save") =>
  steps.filter((step) => step.uses?.startsWith(`actions/cache/${action}@`));
const resolveRun =
  'bash "$GITHUB_WORKSPACE/scripts/resolve-android-gradle-dependencies.sh" $GRADLE_BUILD_ARGS';
const buildRun = "./gradlew $GRADLE_BUILD_ARGS";

it("restores the Gradle downloads, resolves them with retries, then builds once", () => {
  const restore = steps.findIndex((step) => step.uses?.startsWith("actions/cache/restore@"));
  const resolve = steps.findIndex((step) => step.run === resolveRun);
  const build = steps.findIndex((step) => step.run === buildRun);
  expect(restore).toBeGreaterThanOrEqual(0);
  expect(resolve).toBeGreaterThan(restore);
  expect(build).toBeGreaterThan(resolve);
  // No other step runs Gradle, so nothing wraps the compile in a retry.
  expect(steps.filter((step) => step.run?.includes("gradlew"))).toEqual([steps[build]]);
});

it("gives Gradle a longer retry budget than its default of three tries", () => {
  const args = String(jobs.build.env?.GRADLE_BUILD_ARGS).split(" ");
  expect(args).toContain("-Dorg.gradle.internal.repository.max.tentatives=6");
  expect(args).toContain("-Dorg.gradle.internal.repository.initial.backoff=2000");
});

it("saves the Gradle downloads only from main, and only downloads", () => {
  const saves = cacheSteps("save");
  expect(saves).toHaveLength(1);
  expect(saves[0]?.if).toMatch(/^github\.ref == 'refs\/heads\/main' && [^|]+$/);
  expect(String(saves[0]?.with?.path).trim().split("\n")).toEqual([
    "~/.gradle/caches/modules-2",
    "~/.gradle/wrapper/dists",
  ]);
  expect(cacheSteps("restore").map((step) => step.with?.path)).toEqual([saves[0]?.with?.path]);
});

it("names the cache entry on every ref, so a dry run proves that step", () => {
  const naming = steps.filter((step) => step.run?.includes("sha256sum | cut"));
  expect(naming).toHaveLength(1);
  expect(naming[0]?.if).toBeUndefined();
});

it("uses no cache that saves by itself after the job, on any ref", () => {
  for (const step of steps) {
    expect(step.uses ?? "").not.toMatch(/^actions\/cache@|\/setup-gradle@/);
    expect(step.with?.cache).toBeUndefined();
  }
});

it("restores no cache in the job that holds the release key", () => {
  for (const step of jobs.sign.steps) {
    expect(step.uses ?? "").not.toMatch(/cache|setup-/);
  }
});

it("lets no workflow give an untrusted trigger a writable cache", () => {
  const workflows = NodeFS.readdirSync(WORKFLOWS).filter((name) => /\.ya?ml$/.test(name));
  expect(workflows).toContain("mearcode-android.yml");
  expect(workflows.filter((name) => /^\s*cache-mode:.*write/m.test(read(name)))).toEqual([]);
});
