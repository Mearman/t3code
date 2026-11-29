import { assert, describe, it } from "@effect/vitest";
import { DESKTOP_UPDATE_IN_PROGRESS_TTL_MS } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as TestClock from "effect/testing/TestClock";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { HttpClient, HttpClientResponse } from "effect/http";
import { ChildProcessSpawner } from "effect/process";

import * as DesktopConfig from "../app/DesktopConfig.ts";
import * as DesktopEnvironment from "../app/DesktopEnvironment.ts";
import * as DesktopObservability from "../app/DesktopObservability.ts";
import * as DesktopState from "../app/DesktopState.ts";
import * as DesktopAppSettings from "../settings/DesktopAppSettings.ts";
import * as DesktopTelemetryPublisher from "../telemetry/DesktopTelemetryPublisher.ts";
import * as DesktopBrowserHost from "../preview/DesktopBrowserHost.ts";
import * as ElectronDialog from "../electron/ElectronDialog.ts";
import * as ElectronApp from "../electron/ElectronApp.ts";
import * as DesktopWindow from "../window/DesktopWindow.ts";
import * as DesktopWslEnvironment from "../wsl/DesktopWslEnvironment.ts";
import * as DesktopBackendConfiguration from "./DesktopBackendConfiguration.ts";
import * as DesktopBackendPool from "./DesktopBackendPool.ts";
import { setPrimaryUnavailableShown } from "../ipc/methods/window.ts";
import type { DesktopBackendStartConfig } from "./DesktopBackendManager.ts";

// Models the spawner's release for a backend that ignores SIGTERM, without OS signals.
const makeFakeBackendProcess = Effect.fn("test.makeFakeBackendProcess")(function* () {
  const started = yield* Deferred.make<void>();
  const exited = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
  const signals = yield* Queue.unbounded<"SIGTERM" | "SIGKILL">();
  let running = false;
  const killWait = Duration.seconds(1);
  const exit = Effect.sync(() => {
    running = false;
  }).pipe(Effect.andThen(Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0))), Effect.asVoid);
  const layer = Layer.succeed(
    ChildProcessSpawner.ChildProcessSpawner,
    ChildProcessSpawner.make((command) =>
      Effect.gen(function* () {
        if (command._tag !== "StandardCommand") {
          return yield* Effect.die("Expected a standard backend command");
        }
        const terminateGrace = Duration.fromInputUnsafe(command.options.forceKillAfter ?? 0);
        running = true;
        yield* Effect.addFinalizer(() =>
          Effect.gen(function* () {
            yield* Queue.offer(signals, "SIGTERM");
            yield* Effect.sleep(terminateGrace);
            yield* Queue.offer(signals, "SIGKILL");
            yield* Effect.sleep(killWait);
            yield* exit;
          }),
        );
        yield* Deferred.succeed(started, undefined);
        return ChildProcessSpawner.makeHandle({
          pid: ChildProcessSpawner.ProcessId(123),
          stdout: Stream.empty,
          stderr: Stream.empty,
          all: Stream.empty,
          stdin: Sink.drain,
          getInputFd: () => Sink.drain,
          getOutputFd: () => Stream.empty,
          exitCode: Deferred.await(exited),
          isRunning: Effect.sync(() => running),
          kill: () => exit,
          unref: Effect.succeed(Effect.void),
        });
      }),
    ),
  );
  return {
    layer,
    started: Deferred.await(started),
    signals,
    isRunning: Effect.sync(() => running),
    killWait,
  };
});

const runningConfig = {
  _tag: "Spawn",
  executablePath: "/electron",
  args: [],
  entryPath: "/server/bin.mjs",
  cwd: "/server",
  env: {},
  bootstrap: {
    mode: "desktop",
    noBrowser: true,
    port: 3774,
    t3Home: "/tmp/t3",
    host: "127.0.0.1",
    desktopBootstrapToken: "token",
    tailscaleServeEnabled: false,
    tailscaleServePort: 443,
  },
  bootstrapDelivery: "fd3",
  extendEnv: true,
  httpBaseUrl: new URL("http://127.0.0.1:3774"),
  captureOutput: false,
  preflightFailure: Option.none(),
} satisfies DesktopBackendStartConfig;

function layerPool(
  labelRef: Ref.Ref<string>,
  options: {
    readonly config?: DesktopBackendStartConfig;
    readonly resolvePrimary?: Effect.Effect<DesktopBackendStartConfig>;
    readonly onMainContentsCommand?: (
      command: DesktopWindow.MainWindowContentsCommand,
    ) => Effect.Effect<void>;
    readonly fileSystem?: Partial<FileSystem.FileSystem>;
    readonly spawner?: ChildProcessSpawner.ChildProcessSpawner["Service"];
    readonly httpClient?: HttpClient.HttpClient;
    readonly onReady?: Effect.Effect<void>;
    readonly backend?: Effect.Success<ReturnType<typeof makeFakeBackendProcess>>;
    // The recovery worker is a real process with wall-clock deadlines the test clock cannot move.
    readonly withoutRecoveryWorker?: boolean;
  } = {},
): Layer.Layer<
  DesktopBackendPool.DesktopBackendPool | DesktopState.DesktopState | DesktopWindow.DesktopWindow
> {
  const poolLayer =
    options.withoutRecoveryWorker === true
      ? DesktopBackendPool.layerWithRecoveryWorker.pipe(
          Layer.provide(Layer.succeed(DesktopBackendPool.DesktopBackendRecoveryWorker, undefined)),
        )
      : DesktopBackendPool.layer;
  return poolLayer.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        DesktopEnvironment.layer({
          dirname: "/repo/apps/desktop/src",
          homeDirectory: "/test-home",
          platform: "linux",
          processArch: "x64",
          appVersion: "1.2.3",
          appPath: "/repo",
          isPackaged: true,
          resourcesPath: "/missing/resources",
          runningUnderArm64Translation: false,
        }).pipe(
          Layer.provide(
            Layer.mergeAll(Path.layer, DesktopConfig.layerTest({ T3CODE_HOME: "/test-home" })),
          ),
          Layer.orDie,
        ),
        FileSystem.layerNoop(options.fileSystem ?? { exists: () => Effect.succeed(true) }),
        Path.layer,
        options.backend?.layer ??
          Layer.succeed(
            ChildProcessSpawner.ChildProcessSpawner,
            options.spawner ??
              ChildProcessSpawner.make(() => Effect.die("unexpected child process spawn")),
          ),
        Layer.succeed(
          HttpClient.HttpClient,
          options.httpClient ??
            HttpClient.make((request) =>
              options.backend === undefined
                ? Effect.die("unexpected HTTP request")
                : Effect.succeed(
                    HttpClientResponse.fromWeb(request, new Response(null, { status: 200 })),
                  ),
            ),
        ),
        Layer.succeed(DesktopObservability.DesktopBackendOutputLogFactory, {
          forInstance: () =>
            Effect.succeed({
              beginSession: () => Effect.void,
              writeOutputChunk: () => Effect.void,
              persistFailureSnapshot: () => Effect.void,
              persistFailure: () => Effect.void,
              discardSession: Effect.void,
            } satisfies DesktopObservability.DesktopBackendOutputLogShape),
        } satisfies DesktopObservability.DesktopBackendOutputLogFactory["Service"]),
        Layer.succeed(DesktopTelemetryPublisher.DesktopTelemetryPublisher, {
          latest: Effect.succeedNone,
          changes: Stream.empty,
          encoded: Stream.empty,
          handleControlForSource: () => Effect.void,
          removeControlSource: () => Effect.void,
          publishUpdateReport: () => Effect.void,
          updateRequests: Stream.empty,
          updateCommits: Stream.empty,
          updateCancellations: Stream.empty,
        }),
        DesktopBrowserHost.layer,
        Layer.succeed(DesktopBackendConfiguration.DesktopBackendConfiguration, {
          resolvePrimary:
            options.resolvePrimary ??
            (options.config
              ? Effect.succeed(options.config)
              : Effect.die("unexpected primary config resolve")),
          resolvePrimaryLabel: Ref.get(labelRef),
          resolveWsl: () => Effect.die("unexpected WSL config resolve"),
          currentBootstrapToken: Effect.die("unexpected bootstrap token read"),
        } satisfies DesktopBackendConfiguration.DesktopBackendConfiguration["Service"]),
        DesktopAppSettings.layerTest(),
        DesktopState.layer,
        DesktopWslEnvironment.layerTest(),
        Layer.succeed(ElectronDialog.ElectronDialog, {
          pickFolder: () => Effect.die("unexpected folder picker"),
          pickFiles: () => Effect.die("unexpected file picker"),
          showMessageBox: () => Effect.die("unexpected message box"),
          showErrorBox: () => Effect.void,
        } satisfies ElectronDialog.ElectronDialog["Service"]),
        ElectronApp.layer,
        Layer.succeed(DesktopWindow.DesktopWindow, {
          createMain: Effect.die("unexpected window create"),
          ensureMain: Effect.die("unexpected window ensure"),
          revealOrCreateMain: Effect.die("unexpected window reveal"),
          activate: Effect.die("unexpected window activate"),
          createMainIfBackendReady: Effect.die("unexpected window create"),
          showConnectingSplash: Effect.void,
          handleBackendReady: () => options.onReady ?? Effect.void,
          handleBackendNotReady: Effect.void,
          flushMainWindowBounds: Effect.void,
          prepareCaptureReveal: Effect.void,
          dispatchMenuAction: () => Effect.die("unexpected menu action"),
          dispatchSnapShotEvent: () => Effect.void,
          zoomMain: () => Effect.die("unexpected zoom"),
          runMainContentsCommand:
            options.onMainContentsCommand ?? (() => Effect.die("unexpected main contents command")),
          syncAppearance: Effect.void,
        } satisfies DesktopWindow.DesktopWindow["Service"]),
      ),
    ),
  );
}

const markerPath = "/test-home/runtime/desktop-update-in-progress";
const runtimePath = "/test-home/userdata/server-runtime.json";

const makeUpdateMarkerFixture = () =>
  Effect.gen(function* () {
    const allowReady = yield* Deferred.make<void>();
    const runtimeChecked = yield* Deferred.make<void>();
    const markerRemoved = yield* Deferred.make<void>();
    const readyRuns = yield* Queue.unbounded<void>();
    let nextPid = 123;
    const files = new Map([[markerPath, JSON.stringify({ startedAt: 0, expiresAt: 60_000 })]]);
    const removed: string[] = [];
    const config: DesktopBackendStartConfig = {
      _tag: "Spawn",
      executablePath: "/electron",
      args: [],
      entryPath: "/server/bin.mjs",
      cwd: "/server",
      env: {},
      bootstrap: {
        mode: "desktop",
        noBrowser: true,
        port: 3774,
        t3Home: "/test-home",
        host: "127.0.0.1",
        desktopBootstrapToken: "token",
        tailscaleServeEnabled: false,
        tailscaleServePort: 443,
      },
      bootstrapDelivery: "fd3",
      extendEnv: true,
      httpBaseUrl: new URL("http://127.0.0.1:3774"),
      captureOutput: false,
      preflightFailure: Option.none(),
    };
    const layer = layerPool(Ref.makeUnsafe("Local"), {
      config,
      fileSystem: {
        exists: (path) => Effect.succeed(files.has(path) || path === config.entryPath),
        readFileString: (path) =>
          (path === runtimePath ? Deferred.succeed(runtimeChecked, undefined) : Effect.void).pipe(
            Effect.andThen(Effect.sync(() => files.get(path) ?? "")),
          ),
        remove: (path) =>
          Effect.sync(() => {
            removed.push(path);
            files.delete(path);
          }).pipe(
            Effect.andThen(
              path === markerPath ? Deferred.succeed(markerRemoved, undefined) : Effect.void,
            ),
            Effect.asVoid,
          ),
      },
      spawner: ChildProcessSpawner.make(() =>
        Effect.gen(function* () {
          const exited = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
          const exit = Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0)).pipe(
            Effect.asVoid,
          );
          // Like the real spawner, closing the run's scope ends the process.
          yield* Effect.addFinalizer(() => exit);
          return ChildProcessSpawner.makeHandle({
            pid: ChildProcessSpawner.ProcessId(nextPid++),
            stdout: Stream.empty,
            stderr: Stream.empty,
            all: Stream.empty,
            exitCode: Deferred.await(exited),
            isRunning: Effect.succeed(true),
            kill: () => exit,
            stdin: Sink.drain,
            getInputFd: () => Sink.drain,
            getOutputFd: () => Stream.empty,
            unref: Effect.succeed(Effect.void),
          });
        }),
      ),
      httpClient: HttpClient.make((request) =>
        Deferred.await(allowReady).pipe(
          Effect.as(HttpClientResponse.fromWeb(request, new Response(null, { status: 200 }))),
        ),
      ),
      onReady: Queue.offer(readyRuns, undefined).pipe(Effect.asVoid),
    });
    const publishRuntime = (pid: number) =>
      files.set(
        runtimePath,
        JSON.stringify({
          version: 1,
          pid,
          port: 3774,
          origin: "http://127.0.0.1:3774",
          startedAt: "2026-10-27T00:00:00.000Z",
        }),
      );
    return {
      layer,
      files,
      removed,
      allowReady,
      readyRuns,
      runtimeChecked,
      markerRemoved,
      publishRuntime,
    };
  });

describe("DesktopBackendPool", () => {
  it.effect(
    "keeps the update marker after HTTP readiness until the backend publishes its runtime",
    () =>
      Effect.gen(function* () {
        const fixture = yield* makeUpdateMarkerFixture();
        yield* Effect.gen(function* () {
          const pool = yield* DesktopBackendPool.DesktopBackendPool;
          const primary = yield* pool.primary;
          yield* primary.start;
          yield* Deferred.succeed(fixture.allowReady, undefined);
          yield* Queue.take(fixture.readyRuns);
          assert.isTrue(
            fixture.files.has(markerPath),
            "a launcher could neither wait nor adopt between readiness and publication",
          );
          yield* Deferred.await(fixture.runtimeChecked);
          yield* TestClock.adjust(Duration.seconds(5));
          assert.isTrue(fixture.files.has(markerPath));
          fixture.publishRuntime(456);
          yield* TestClock.adjust(Duration.seconds(1));
          assert.isTrue(
            fixture.files.has(markerPath),
            "another process's runtime is not the replacement",
          );
          fixture.publishRuntime(123);
          yield* TestClock.adjust(Duration.seconds(1));
          yield* Deferred.await(fixture.markerRemoved);
          assert.deepEqual(fixture.removed, [markerPath]);
        }).pipe(Effect.provide(fixture.layer));
      }),
  );

  it.effect("leaves a replacement update marker written while an earlier wait is pending", () =>
    Effect.gen(function* () {
      const fixture = yield* makeUpdateMarkerFixture();
      yield* Effect.gen(function* () {
        const pool = yield* DesktopBackendPool.DesktopBackendPool;
        const primary = yield* pool.primary;
        yield* primary.start;
        yield* Deferred.succeed(fixture.allowReady, undefined);
        yield* Queue.take(fixture.readyRuns);
        yield* Deferred.await(fixture.runtimeChecked);
        yield* TestClock.adjust(Duration.millis(DESKTOP_UPDATE_IN_PROGRESS_TTL_MS - 1_000));
        const replacement = JSON.stringify({ startedAt: 59_000, expiresAt: 119_000 });
        fixture.files.set(markerPath, replacement);
        yield* TestClock.adjust(Duration.millis(DESKTOP_UPDATE_IN_PROGRESS_TTL_MS));
        assert.equal(fixture.files.get(markerPath), replacement);
        assert.deepEqual(fixture.removed, []);
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("a later backend run's readiness supersedes the earlier run's marker wait", () =>
    Effect.gen(function* () {
      const fixture = yield* makeUpdateMarkerFixture();
      yield* Effect.gen(function* () {
        const pool = yield* DesktopBackendPool.DesktopBackendPool;
        const primary = yield* pool.primary;
        yield* primary.start;
        yield* Deferred.succeed(fixture.allowReady, undefined);
        yield* Queue.take(fixture.readyRuns);
        yield* Deferred.await(fixture.runtimeChecked);
        yield* TestClock.adjust(Duration.seconds(30));
        yield* primary.stop();
        yield* primary.start;
        yield* Queue.take(fixture.readyRuns);
        yield* TestClock.adjust(Duration.seconds(31));
        assert.isTrue(
          fixture.files.has(markerPath),
          "the earlier run's wait must not end the later run's handoff",
        );
        assert.deepEqual(fixture.removed, []);
        fixture.publishRuntime(124);
        yield* TestClock.adjust(Duration.millis(100));
        yield* Deferred.await(fixture.markerRemoved);
        assert.deepEqual(fixture.removed, [markerPath]);
      }).pipe(Effect.provide(fixture.layer));
    }),
  );

  it.effect("unregister during pool quit does not interrupt sibling stops", () =>
    Effect.gen(function* () {
      const backend = yield* makeFakeBackendProcess();
      yield* Effect.gen(function* () {
        const pool = yield* DesktopBackendPool.DesktopBackendPool;
        const id = DesktopBackendPool.BackendInstanceId("wsl:Ubuntu");
        const ready = yield* Deferred.make<void>();
        const siblingStarted = yield* Deferred.make<void>();
        const finishSibling = yield* Deferred.make<void>();
        let siblingCompleted = false;
        const instance = yield* pool.register({
          id,
          label: Effect.succeed("WSL (Ubuntu)"),
          configResolve: Effect.succeed(runningConfig),
          onReady: () => Deferred.succeed(ready, undefined).pipe(Effect.asVoid),
        });
        yield* instance.start;
        yield* backend.started;
        yield* Deferred.await(ready);
        const quitFiber = yield* Effect.all(
          [
            instance.stop({ timeout: Duration.seconds(5) }),
            Deferred.succeed(siblingStarted, undefined).pipe(
              Effect.andThen(Deferred.await(finishSibling)),
              Effect.andThen(
                Effect.sync(() => {
                  siblingCompleted = true;
                }),
              ),
            ),
          ],
          { concurrency: "unbounded" },
        ).pipe(Effect.forkChild);
        yield* Deferred.await(siblingStarted);
        assert.equal(yield* Queue.take(backend.signals), "SIGTERM");
        const unregisterFiber = yield* pool.unregister(id).pipe(Effect.forkChild);
        yield* TestClock.adjust(Duration.seconds(5));
        assert.equal(yield* Queue.take(backend.signals), "SIGKILL");
        assert.isUndefined(quitFiber.pollUnsafe());
        assert.isUndefined(unregisterFiber.pollUnsafe());
        assert.isTrue(yield* backend.isRunning);
        yield* TestClock.adjust(backend.killWait);
        yield* Fiber.join(unregisterFiber);
        yield* Deferred.succeed(finishSibling, undefined);
        yield* Fiber.join(quitFiber);

        assert.isTrue(siblingCompleted);
        assert.isFalse(yield* backend.isRunning);
        assert.isTrue(Option.isNone((yield* instance.snapshot).activePid));
        assert.isTrue(Option.isNone(yield* pool.get(id)));
      }).pipe(Effect.provide(layerPool(Ref.makeUnsafe("Windows"), { backend })));
    }),
  );

  it.effect("unregister stops the registered instance", () =>
    Effect.gen(function* () {
      const id = DesktopBackendPool.BackendInstanceId("wsl:Ubuntu");
      const pool = yield* DesktopBackendPool.DesktopBackendPool;
      const instance = yield* pool.register({
        id,
        label: Effect.succeed("WSL (Ubuntu)"),
        configResolve: Effect.succeed({
          ...runningConfig,
          preflightFailure: Option.some({ reason: "WSL starting", fatal: false }),
        }),
      });
      yield* instance.start;
      assert.equal((yield* instance.snapshot).restartScheduled, true);

      yield* pool.unregister(id);

      const stopped = yield* instance.snapshot;
      assert.equal(stopped.desiredRunning, false);
      assert.equal(stopped.restartScheduled, false);
      assert.equal(Option.isNone(yield* pool.get(id)), true);
    }).pipe(Effect.provide(layerPool(Ref.makeUnsafe("Windows")))),
  );

  it.effect("reloads a main window that read the WSL endpoint before the Windows fallback", () =>
    Effect.gen(function* () {
      const events: string[] = [];
      let resolves = 0;
      const resolvePrimary = Effect.sync(() =>
        resolves++ === 0
          ? {
              ...runningConfig,
              preflightFailure: Option.some({
                reason: "WSL still unavailable",
                fatal: false,
                retryLimit: 1,
              }),
            }
          : runningConfig,
      );
      const ready = yield* Deferred.make<void>();
      yield* Effect.gen(function* () {
        const primary = yield* (yield* DesktopBackendPool.DesktopBackendPool).primary;
        yield* primary.start;
        yield* TestClock.adjust(Duration.seconds(1));
        yield* Deferred.await(ready);

        assert.deepEqual(events, ["reload", "ready"]);
      }).pipe(
        Effect.provide(
          layerPool(Ref.makeUnsafe("WSL"), {
            resolvePrimary,
            spawner: ChildProcessSpawner.make(() =>
              Effect.gen(function* () {
                const exited = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
                const exit = Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0)).pipe(
                  Effect.asVoid,
                );
                yield* Effect.addFinalizer(() => exit);
                return ChildProcessSpawner.makeHandle({
                  pid: ChildProcessSpawner.ProcessId(123),
                  stdout: Stream.empty,
                  stderr: Stream.empty,
                  all: Stream.empty,
                  exitCode: Deferred.await(exited),
                  isRunning: Effect.succeed(true),
                  kill: () => exit,
                  stdin: Sink.drain,
                  getInputFd: () => Sink.drain,
                  getOutputFd: () => Stream.empty,
                  unref: Effect.succeed(Effect.void),
                });
              }),
            ),
            httpClient: HttpClient.make((request) =>
              Effect.succeed(
                HttpClientResponse.fromWeb(request, new Response(null, { status: 200 })),
              ),
            ),
            onMainContentsCommand: (command) => Effect.sync(() => void events.push(command)),
            onReady: Effect.sync(() => void events.push("ready")).pipe(
              Effect.andThen(Deferred.succeed(ready, undefined)),
              Effect.asVoid,
            ),
          }),
        ),
      );
    }),
  );

  describe("main window reload when the primary becomes ready", () => {
    // Each spawned backend answers at once and runs until the test ends it.
    const restartablePool = (events: string[], readyRuns: Queue.Queue<void>) => {
      const exits: Array<Deferred.Deferred<ChildProcessSpawner.ExitCode>> = [];
      const layer = layerPool(Ref.makeUnsafe("Local"), {
        config: runningConfig,
        // Only the server entry exists, so no update marker holds a restart back.
        fileSystem: { exists: (path) => Effect.succeed(path === runningConfig.entryPath) },
        withoutRecoveryWorker: true,
        spawner: ChildProcessSpawner.make(() =>
          Effect.gen(function* () {
            const exited = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
            exits.push(exited);
            const exit = Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0)).pipe(
              Effect.asVoid,
            );
            yield* Effect.addFinalizer(() => exit);
            return ChildProcessSpawner.makeHandle({
              pid: ChildProcessSpawner.ProcessId(100 + exits.length),
              stdout: Stream.empty,
              stderr: Stream.empty,
              all: Stream.empty,
              exitCode: Deferred.await(exited),
              isRunning: Effect.succeed(true),
              kill: () => exit,
              stdin: Sink.drain,
              getInputFd: () => Sink.drain,
              getOutputFd: () => Stream.empty,
              unref: Effect.succeed(Effect.void),
            });
          }),
        ),
        httpClient: HttpClient.make((request) =>
          Effect.succeed(HttpClientResponse.fromWeb(request, new Response(null, { status: 200 }))),
        ),
        onMainContentsCommand: (command) => Effect.sync(() => void events.push(command)),
        onReady: Effect.sync(() => void events.push("ready")).pipe(
          Effect.andThen(Queue.offer(readyRuns, undefined)),
          Effect.asVoid,
        ),
      });
      // The backend dies at the same address and the pool starts it again.
      const crash = Effect.suspend(() => {
        const current = exits.at(-1);
        if (current === undefined) return Effect.die("no backend has started");
        return Deferred.succeed(current, ChildProcessSpawner.ExitCode(1));
      });
      return { layer, crash };
    };

    const awaitReady = (readyRuns: Queue.Queue<void>) =>
      Effect.gen(function* () {
        for (let tick = 0; tick < 50; tick++) {
          if (Option.isSome(yield* Queue.poll(readyRuns))) return;
          yield* TestClock.adjust(Duration.millis(200));
        }
        return yield* Effect.die("the primary never became ready");
      });

    const markShownByRenderer = Effect.gen(function* () {
      const { mainPage } = yield* DesktopState.DesktopState;
      yield* Ref.update(mainPage, (page) => ({ ...page, showsPrimaryUnavailable: true }));
    });

    // What the main window does when its reload starts the next page.
    const loadNextPage = Effect.gen(function* () {
      const { mainPage } = yield* DesktopState.DesktopState;
      yield* Ref.update(mainPage, DesktopState.nextMainPage);
    });

    const reportFailing = Effect.gen(function* () {
      const { primaryBackendStartup } = yield* DesktopState.DesktopState;
      yield* SubscriptionRef.set(primaryBackendStartup, {
        _tag: "Failing",
        reason: "The server using this T3 home is not answering.",
        managedPolicy: false,
        output: "",
      });
    });

    it.effect("reloads a window that showed the primary unavailable before its first start", () =>
      Effect.gen(function* () {
        const events: string[] = [];
        const readyRuns = yield* Queue.unbounded<void>();
        const pool = restartablePool(events, readyRuns);
        yield* Effect.gen(function* () {
          yield* markShownByRenderer;
          yield* (yield* (yield* DesktopBackendPool.DesktopBackendPool).primary).start;
          yield* awaitReady(readyRuns);

          assert.deepEqual(events, ["reload", "ready"]);
        }).pipe(Effect.provide(pool.layer));
      }),
    );

    it.effect("leaves a working window alone when the primary recovers at the same address", () =>
      Effect.gen(function* () {
        const events: string[] = [];
        const readyRuns = yield* Queue.unbounded<void>();
        const pool = restartablePool(events, readyRuns);
        yield* Effect.gen(function* () {
          yield* (yield* (yield* DesktopBackendPool.DesktopBackendPool).primary).start;
          yield* awaitReady(readyRuns);
          yield* pool.crash;
          yield* awaitReady(readyRuns);

          assert.deepEqual(events, ["ready", "ready"]);
        }).pipe(Effect.provide(pool.layer));
      }),
    );

    it.effect("leaves a working window alone when a primary reported failing recovers", () =>
      Effect.gen(function* () {
        const events: string[] = [];
        const readyRuns = yield* Queue.unbounded<void>();
        const pool = restartablePool(events, readyRuns);
        yield* Effect.gen(function* () {
          yield* (yield* (yield* DesktopBackendPool.DesktopBackendPool).primary).start;
          yield* awaitReady(readyRuns);
          yield* pool.crash;
          yield* reportFailing;
          yield* awaitReady(readyRuns);

          assert.deepEqual(events, ["ready", "ready"]);
        }).pipe(Effect.provide(pool.layer));
      }),
    );

    it.effect("reloads a window once for one error page, not again after the next page loads", () =>
      Effect.gen(function* () {
        const events: string[] = [];
        const readyRuns = yield* Queue.unbounded<void>();
        const pool = restartablePool(events, readyRuns);
        yield* Effect.gen(function* () {
          yield* markShownByRenderer;
          yield* (yield* (yield* DesktopBackendPool.DesktopBackendPool).primary).start;
          yield* awaitReady(readyRuns);
          yield* loadNextPage;
          yield* pool.crash;
          yield* awaitReady(readyRuns);

          assert.deepEqual(events, ["reload", "ready", "ready"]);
        }).pipe(Effect.provide(pool.layer));
      }),
    );

    it.effect(
      "reloads a window that gave up during an outage after the primary had been ready",
      () =>
        Effect.gen(function* () {
          const events: string[] = [];
          const readyRuns = yield* Queue.unbounded<void>();
          const pool = restartablePool(events, readyRuns);
          yield* Effect.gen(function* () {
            yield* (yield* (yield* DesktopBackendPool.DesktopBackendPool).primary).start;
            yield* awaitReady(readyRuns);
            yield* pool.crash;
            yield* markShownByRenderer;
            yield* awaitReady(readyRuns);

            assert.deepEqual(events, ["ready", "reload", "ready"]);
          }).pipe(Effect.provide(pool.layer));
        }),
    );

    it.effect("does not reload again for a page already being reloaded", () =>
      Effect.gen(function* () {
        const events: string[] = [];
        const readyRuns = yield* Queue.unbounded<void>();
        const pool = restartablePool(events, readyRuns);
        yield* Effect.gen(function* () {
          const { mainPage } = yield* DesktopState.DesktopState;
          // The page reported the error page, and a reload of it was already requested.
          yield* Ref.update(mainPage, (page) => ({
            ...page,
            showsPrimaryUnavailable: true,
            reloadRequested: true,
          }));
          yield* (yield* (yield* DesktopBackendPool.DesktopBackendPool).primary).start;
          yield* awaitReady(readyRuns);

          assert.deepEqual(events, ["ready"]);
        }).pipe(Effect.provide(pool.layer));
      }),
    );

    it.effect("reloads once per recovery while every reloaded page reports the error page", () =>
      Effect.gen(function* () {
        const events: string[] = [];
        const readyRuns = yield* Queue.unbounded<void>();
        const pool = restartablePool(events, readyRuns);
        yield* Effect.gen(function* () {
          const { mainPage } = yield* DesktopState.DesktopState;
          // What the main window's preload and renderer do for a page that shows the error page.
          const failingPage = Effect.gen(function* () {
            const { load } = yield* Ref.updateAndGet(mainPage, DesktopState.nextMainPage);
            yield* setPrimaryUnavailableShown.handler({ load, shown: true });
          });
          yield* failingPage;
          yield* (yield* (yield* DesktopBackendPool.DesktopBackendPool).primary).start;
          yield* awaitReady(readyRuns);
          for (let page = 0; page < 3; page++) yield* failingPage;
          assert.deepEqual(events, ["reload", "ready"]);

          yield* pool.crash;
          yield* awaitReady(readyRuns);
          for (let page = 0; page < 3; page++) yield* failingPage;
          assert.deepEqual(events, ["reload", "ready", "reload", "ready"]);
        }).pipe(Effect.provide(pool.layer));
      }),
    );

    // What the main window's preload and renderer do for a page that shows the error page.
    const reportFailingPage = Effect.gen(function* () {
      const { mainPage } = yield* DesktopState.DesktopState;
      const { load } = yield* Ref.updateAndGet(mainPage, DesktopState.nextMainPage);
      yield* setPrimaryUnavailableShown.handler({ load, shown: true });
    });
    const reloadCount = (events: ReadonlyArray<string>) =>
      events.filter((event) => event === "reload").length;

    it.effect(
      "reloads once per readiness when pages start failing after the primary is ready",
      () =>
        Effect.gen(function* () {
          const events: string[] = [];
          const readyRuns = yield* Queue.unbounded<void>();
          const pool = restartablePool(events, readyRuns);
          yield* Effect.gen(function* () {
            yield* (yield* (yield* DesktopBackendPool.DesktopBackendPool).primary).start;
            yield* awaitReady(readyRuns);
            for (let page = 0; page < 3; page++) yield* reportFailingPage;
            assert.equal(reloadCount(events), 1);

            yield* pool.crash;
            yield* awaitReady(readyRuns);
            for (let page = 0; page < 3; page++) yield* reportFailingPage;
            assert.equal(reloadCount(events), 2);
          }).pipe(Effect.provide(pool.layer));
        }),
    );

    it.effect("an unused readiness gives the next one no second reload", () =>
      Effect.gen(function* () {
        const events: string[] = [];
        const readyRuns = yield* Queue.unbounded<void>();
        const pool = restartablePool(events, readyRuns);
        yield* Effect.gen(function* () {
          yield* (yield* (yield* DesktopBackendPool.DesktopBackendPool).primary).start;
          yield* awaitReady(readyRuns);
          yield* pool.crash;
          // Reported while the primary is down, so the next readiness reloads the window.
          yield* reportFailingPage;
          yield* awaitReady(readyRuns);
          for (let page = 0; page < 3; page++) yield* reportFailingPage;

          assert.equal(reloadCount(events), 1);
        }).pipe(Effect.provide(pool.layer));
      }),
    );

    it.effect("reloads the main window once per page, however many reasons arrive", () =>
      Effect.gen(function* () {
        const reloads: string[] = [];
        const mainPage = yield* Ref.make<DesktopState.MainPageState>({
          load: 0,
          showsPrimaryUnavailable: true,
          reloadRequested: false,
        });
        const reloadMain = DesktopBackendPool.reloadMainOncePerPageLoad(mainPage, {
          runMainContentsCommand: (command) => Effect.sync(() => void reloads.push(command)),
        });
        // A recovered primary, then its renewed session, before the reload starts the next page.
        yield* reloadMain;
        yield* reloadMain;
        assert.deepEqual(reloads, ["reload"]);
        // A session renewed after the next page started still reaches that page.
        yield* Ref.update(mainPage, DesktopState.nextMainPage);
        yield* reloadMain;
        assert.deepEqual(reloads, ["reload", "reload"]);
      }),
    );
  });
});
