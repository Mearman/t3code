import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- The fake login shell is a script the real probe spawns.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- The fake login shell is a script the real probe spawns.
import * as NodePath from "node:path";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- Real time for the fake shell process while the test clock stands.
import * as NodeTimersPromises from "node:timers/promises";
import { assert } from "vite-plus/test";

import { LoginShellPathUnread } from "../os-jank.ts";
import * as DesktopTelemetryReceiver from "../resourceTelemetry/DesktopTelemetryReceiver.ts";
import * as ProviderHostPathWatcher from "./ProviderHostPathWatcher.ts";
import * as ProviderRegistry from "./ProviderRegistry.ts";

// A login shell that answers only from its second run, as one on a busy machine does once the machine settles.
const slowLoginShell = (dir: string) => {
  const shell = NodePath.join(dir, "bash");
  NodeFS.writeFileSync(
    shell,
    [
      "#!/bin/sh",
      `echo run >> "${dir}/runs"`,
      `[ "$(wc -l < "${dir}/runs")" -gt 1 ] || exit 1`,
      'printf "__T3CODE_ENV_PATH_START__\\n/opt/tools/bin\\n__T3CODE_ENV_PATH_END__\\n"',
    ].join("\n"),
    { mode: 0o755 },
  );
  return shell;
};

const watch = (loginShellPathUnread: boolean) =>
  Effect.gen(function* () {
    const dir = yield* Effect.acquireRelease(
      Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-path-"))),
      (path) => Effect.sync(() => NodeFS.rmSync(path, { recursive: true, force: true })),
    );
    const env: NodeJS.ProcessEnv = { SHELL: slowLoginShell(dir), PATH: "/usr/bin" };
    const pathsAtRebuild: Array<string | undefined> = [];
    yield* Layer.build(
      ProviderHostPathWatcher.layer.pipe(
        Layer.provide(
          Layer.mock(ProviderRegistry.ProviderRegistry)({
            rebuildMissingAndRefresh: Effect.sync(() => {
              pathsAtRebuild.push(env.PATH);
              return [];
            }),
          }),
        ),
        Layer.provide(DesktopTelemetryReceiver.layerTest({})),
        Layer.provide(Layer.succeed(LoginShellPathUnread, loginShellPathUnread)),
        Layer.provide(Layer.succeed(HostProcess.Platform, "linux")),
        Layer.provide(Layer.succeed(HostProcess.Environment, env)),
      ),
    );
    const runs = () => {
      const log = NodePath.join(dir, "runs");
      return NodeFS.existsSync(log) ? NodeFS.readFileSync(log, "utf8").trim().split("\n").length : 0;
    };
    // The shell is a real process: give it real time after each step of the test clock.
    const pass = (duration: Duration.Input) =>
      TestClock.adjust(duration).pipe(
        Effect.andThen(Effect.promise(() => NodeTimersPromises.setTimeout(50))),
      );
    return { pathsAtRebuild, runs, pass };
  });

it.layer(NodeServices.layer)("ProviderHostPathWatcher", (it) => {
  it.effect("reads a PATH missed at startup again until a shell gives it, then rebuilds", () =>
    Effect.gen(function* () {
      const { pathsAtRebuild, runs, pass } = yield* watch(true);

      yield* pass("29 seconds");
      assert.equal(runs(), 0);

      for (let step = 0; step < 200 && pathsAtRebuild.length === 0; step++) yield* pass("1 minute");
      assert.deepEqual(pathsAtRebuild, ["/opt/tools/bin:/usr/bin"]);
      assert.equal(runs(), 2);

      for (let step = 0; step < 5; step++) yield* pass("10 minutes");
      assert.equal(runs(), 2);
      assert.equal(pathsAtRebuild.length, 1);
    }),
  );

  it.effect("asks no shell when the startup read answered", () =>
    Effect.gen(function* () {
      const { pathsAtRebuild, runs, pass } = yield* watch(false);

      for (let step = 0; step < 5; step++) yield* pass("10 minutes");

      assert.equal(runs(), 0);
      assert.equal(pathsAtRebuild.length, 0);
    }),
  );
});
