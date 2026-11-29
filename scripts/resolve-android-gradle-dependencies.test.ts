// @effect-diagnostics nodeBuiltinImport:off - Runs the shell script the build job uses.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { expect, it } from "vite-plus/test";

const SCRIPT = NodePath.join(import.meta.dirname, "resolve-android-gradle-dependencies.sh");

const failure = (...wentWrong: ReadonlyArray<string>) =>
  ["FAILURE: Build failed with an exception.", "", "* What went wrong:", ...wentWrong, ""].join(
    "\n",
  );

// Gradle's whole report when a repository answers a plugin lookup with a 429 or 5xx.
const PLUGIN_NOT_FOUND = failure(
  "Plugin [id: 'org.gradle.toolchains.foojay-resolver-convention', version: '1.0.0'] was not found in any of the following sources:",
  "",
  "- Gradle Core Plugins (plugin is not in 'org.gradle' namespace)",
  "- Included Builds (No included builds contain this plugin)",
  "- Plugin Repositories (could not resolve plugin artifact 'org.gradle.toolchains.foojay-resolver-convention:org.gradle.toolchains.foojay-resolver-convention.gradle.plugin:1.0.0')",
  "  Searched in the following repositories:",
  "    MavenRepo",
  "    Google",
  "    Gradle Central Plugin Repository",
);

const RATE_LIMITED = failure(
  "Could not determine the dependencies of task ':app:mergeReleaseNativeLibs'.",
  "> Could not resolve com.example:library:1.0.0.",
  "   > Could not GET 'https://repo.example.com/library-1.0.0.pom'. Received status code 429 from server: Too Many Requests",
);

// The wrapper fails before Gradle starts, so there is no failure report.
const WRAPPER_DOWNLOAD = [
  "Downloading https://services.gradle.org/distributions/gradle-9.4.1-bin.zip",
  'Exception in thread "main" java.io.IOException: Server returned HTTP response code: 503 for URL: https://services.gradle.org/distributions/gradle-9.4.1-bin.zip',
  "\tat org.gradle.wrapper.Download.downloadInternal(SourceFile)",
].join("\n");

const COMPILE_ERROR = failure(
  "Execution failed for task ':gradle-plugin:shared:compileKotlin'.",
  "> A failure occurred while executing org.jetbrains.kotlin.compilerRunner.GradleCompilerRunnerWithWorkers$GradleKotlinCompilerWorkAction",
  "   > Compilation error. See log for more details",
);

interface Attempt {
  readonly status: number;
  readonly output: string;
}

/** Runs the script against a `gradlew` that plays one attempt per call, repeating the last. */
function resolve(attempts: ReadonlyArray<Attempt>) {
  const directory = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-gradle-resolve-"));
  try {
    const executable = (name: string, script: string) =>
      NodeFS.writeFileSync(NodePath.join(directory, name), `#!/bin/bash\n${script}\n`, {
        mode: 0o755,
      });
    attempts.forEach(({ status, output }, index) => {
      NodeFS.writeFileSync(NodePath.join(directory, `output-${index + 1}`), output);
      NodeFS.writeFileSync(NodePath.join(directory, `status-${index + 1}`), String(status));
    });
    executable(
      "gradlew",
      [
        'echo "$*" >> calls',
        'n=$(wc -l < calls | tr -d " ")',
        `if ((n > ${attempts.length})); then n=${attempts.length}; fi`,
        'cat "output-$n"',
        'exit "$(cat "status-$n")"',
      ].join("\n"),
    );
    executable("sleep", `echo "$1" >> "${directory}/waits"`);
    const result = NodeChildProcess.spawnSync("bash", [SCRIPT, ":app:assembleRelease", "-Pa=b"], {
      cwd: directory,
      env: { ...process.env, PATH: `${directory}:${process.env.PATH}` },
    });
    const lines = (name: string) => {
      const file = NodePath.join(directory, name);
      return NodeFS.existsSync(file) ? NodeFS.readFileSync(file, "utf8").trim().split("\n") : [];
    };
    return { status: result.status, calls: lines("calls"), waits: lines("waits") };
  } finally {
    NodeFS.rmSync(directory, { recursive: true, force: true });
  }
}

const passed: Attempt = { status: 0, output: "BUILD SUCCESSFUL" };
const failed = (output: string): Attempt => ({ status: 7, output });

it("dry-runs the given build once when it resolves", () => {
  expect(resolve([passed])).toEqual({
    status: 0,
    calls: [":app:assembleRelease -Pa=b --dry-run"],
    waits: [],
  });
});

it.each([
  ["a plugin reported as not found", PLUGIN_NOT_FOUND],
  ["a rate-limited dependency", RATE_LIMITED],
  ["a failed wrapper download", WRAPPER_DOWNLOAD],
])("tries again after %s", (_, output) => {
  const run = resolve([failed(output), passed]);
  expect(run.status).toBe(0);
  expect(run.calls).toHaveLength(2);
});

it("gives up after four attempts, waiting longer each time, with Gradle's status", () => {
  const run = resolve([failed(PLUGIN_NOT_FOUND)]);
  expect(run.status).toBe(7);
  expect(run.calls).toHaveLength(4);
  expect(run.waits).toEqual(["30", "60", "120"]);
});

it.each([
  ["a compile error", COMPILE_ERROR],
  [
    "a compile error that follows a download warning",
    `Received status code 503 from server\n${COMPILE_ERROR}`,
  ],
  [
    "a compile error reported beside a failed download",
    `${RATE_LIMITED}\n${COMPILE_ERROR.replace("FAILURE: Build failed with an exception.", "")}`,
  ],
  [
    "a configuration error",
    `Could not GET: Read timed out\n${failure("A problem occurred evaluating project ':app'.")}`,
  ],
  [
    "a refused request",
    failure("> Could not resolve it.", "> Received status code 403 from server"),
  ],
])("does not retry %s", (_, output) => {
  const run = resolve([failed(output), passed]);
  expect(run.status).toBe(7);
  expect(run.calls).toHaveLength(1);
});
