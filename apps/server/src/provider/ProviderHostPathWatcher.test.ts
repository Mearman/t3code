import { it } from "@effect/vitest";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import { assert, describe } from "vite-plus/test";

import { LoginShellPathUnread } from "../os-jank.ts";
import * as DesktopTelemetryReceiver from "../resourceTelemetry/DesktopTelemetryReceiver.ts";
import * as ProviderHostPathWatcher from "./ProviderHostPathWatcher.ts";
import * as ProviderRegistry from "./ProviderRegistry.ts";

const shellRun = (exitCode: number, stdout: string) =>
  ChildProcessSpawner.makeHandle({
    pid: ChildProcessSpawner.ProcessId(1),
    exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(exitCode)),
    isRunning: Effect.succeed(false),
    kill: () => Effect.void,
    unref: Effect.succeed(Effect.void),
    stdin: Sink.drain,
    stdout: Stream.make(new TextEncoder().encode(stdout)),
    stderr: Stream.empty,
    all: Stream.empty,
    getInputFd: () => Sink.drain,
    getOutputFd: () => Stream.empty,
  });

// The login shell fails its first run, as one on a busy machine does, and answers from the second.
const watch = (loginShellPathUnread: boolean) =>
  Effect.gen(function* () {
    const env: NodeJS.ProcessEnv = { SHELL: "/bin/zsh", PATH: "/usr/bin" };
    let runs = 0;
    const pathsAtRebuild: Array<string | undefined> = [];
    const spawner = ChildProcessSpawner.make(() =>
      Effect.sync(() => {
        runs += 1;
        return runs === 1
          ? shellRun(1, "")
          : shellRun(0, "__T3CODE_ENV_PATH_START__\n/opt/tools/bin\n__T3CODE_ENV_PATH_END__\n");
      }),
    );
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
        Layer.provide(Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, spawner)),
        Layer.provide(Layer.succeed(LoginShellPathUnread, loginShellPathUnread)),
        Layer.provide(Layer.succeed(HostProcess.Platform, "linux")),
        Layer.provide(Layer.succeed(HostProcess.Environment, env)),
      ),
    );
    const pass = (duration: Duration.Input) => TestClock.adjust(duration);
    return { pathsAtRebuild, runs: () => runs, pass };
  });

describe("ProviderHostPathWatcher", () => {
  it.effect("reads a PATH missed at startup again until a shell gives it, then rebuilds", () =>
    Effect.gen(function* () {
      const { pathsAtRebuild, runs, pass } = yield* watch(true);

      yield* pass("29 seconds");
      assert.equal(runs(), 0);

      yield* pass("1 second");
      assert.equal(runs(), 1);
      assert.equal(pathsAtRebuild.length, 0);

      // The second wait is twice the first.
      yield* pass("59 seconds");
      assert.equal(runs(), 1);
      yield* pass("1 second");
      assert.deepEqual(pathsAtRebuild, ["/opt/tools/bin:/usr/bin"]);
      assert.equal(runs(), 2);

      yield* pass("1 hour");
      assert.equal(runs(), 2);
      assert.equal(pathsAtRebuild.length, 1);
    }),
  );

  it.effect("asks no shell when the startup read answered", () =>
    Effect.gen(function* () {
      const { pathsAtRebuild, runs, pass } = yield* watch(false);

      yield* pass("1 hour");

      assert.equal(runs(), 0);
      assert.equal(pathsAtRebuild.length, 0);
    }),
  );
});
