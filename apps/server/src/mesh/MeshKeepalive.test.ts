// @effect-diagnostics nodeBuiltinImport:off - A proxy that can go dark stands in for a dead route.
import * as NodeNet from "node:net";
import * as NodeTimers from "node:timers";

import { NodeHttpServer } from "@effect/platform-node";
import {
  generateMeshIdentityKeyPair,
  meshIdentityFingerprint,
} from "@t3tools/shared/mesh/identity";
import {
  MESH_KEEPALIVE_INTERVAL_MS,
  MESH_KEEPALIVE_MAX_MISSES,
} from "@t3tools/shared/mesh/keepalive";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import { expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import {
  certified,
  closesWithin,
  entryFor,
  linking,
  meshSettings,
  rawChannel,
  serveMachine,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import { MeshChannelLimits } from "./MeshChannelRoute.ts";

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
// The bounds a deployment relies on, stated apart from the constants so a looser one fails.
const STATED_INTERVAL_MS = 15_000;
const STATED_MAX_MISSES = 3;

/** A proxy to `url` that can swallow every byte both ways, and counts connections made. */
const darkeningProxy = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<{
          readonly url: string;
          readonly setDark: (dark: boolean) => void;
          readonly connections: () => number;
          readonly server: NodeNet.Server;
          readonly sockets: Set<NodeNet.Socket>;
        }>((resolve) => {
          const target = new URL(url);
          let dark = false;
          let connections = 0;
          const sockets = new Set<NodeNet.Socket>();
          const server = NodeNet.createServer((client) => {
            connections += 1;
            const upstream = NodeNet.connect(Number(target.port), target.hostname);
            for (const socket of [client, upstream]) {
              sockets.add(socket);
              socket.on("error", () => {});
              socket.on("close", () => {
                client.destroy();
                upstream.destroy();
              });
            }
            client.on("data", (chunk: Buffer) => {
              if (!dark) upstream.write(chunk);
            });
            upstream.on("data", (chunk: Buffer) => {
              if (!dark) client.write(chunk);
            });
          });
          server.listen(0, "127.0.0.1", () => {
            const address = server.address();
            const port = typeof address === "object" && address !== null ? address.port : 0;
            resolve({
              url: `http://127.0.0.1:${port}/`,
              setDark: (value) => {
                dark = value;
              },
              connections: () => connections,
              server,
              sockets,
            });
          });
        }),
    ),
    (proxy) =>
      Effect.sync(() => {
        for (const socket of proxy.sockets) socket.destroy();
        proxy.server.close();
      }),
  );

// Real time a closed connection has to show it is closed; the idle limit runs on the test clock.
const SETTLE_MS = 2_000;

/** Settles true with the socket's next bytes, false if it closes first: an event, not a wait. */
const nextData = (socket: NodeNet.Socket) =>
  Effect.promise(
    () =>
      new Promise<boolean>((resolve) => {
        if (socket.destroyed) return resolve(false);
        socket.once("data", () => resolve(true));
        socket.once("close", () => resolve(false));
      }),
  );

/** Moves the test clock in steps no longer than one interval, so each tick runs and re-arms. */
const advance = (ms: number) =>
  Effect.gen(function* () {
    for (let left = ms; left > 0; left -= MESH_KEEPALIVE_INTERVAL_MS) {
      yield* TestClock.adjust(Duration.millis(Math.min(left, MESH_KEEPALIVE_INTERVAL_MS)));
      yield* settle;
    }
  });

/**
 * Lets fibers the clock just woke run to their next sleep: a few turns of the event loop, which
 * the layer's fibers are scheduled on, with no time passing on either clock.
 */
const settle = Effect.gen(function* () {
  for (let turn = 0; turn < 5; turn += 1) {
    yield* Effect.yieldNow;
    yield* Effect.promise(() => new Promise<void>((resolve) => NodeTimers.setImmediate(resolve)));
  }
});

const LONG_ANONYMOUS = {
  ...MeshChannelLimits.defaultValue().anonymous,
  idleLimit: Duration.days(1),
  lifetime: Duration.days(1),
};

const machine = (features?: number) =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const settings = yield* meshSettings;
    const b = yield* serveMachine({
      descriptor: withIdentity(box, identity),
      proof: identity,
      channel: certified(identity, box.environmentId),
      settings: settings.layer,
      // The responder's own idle limit and lifetime would end a quiet channel before the
      // initiator's keepalive had missed enough, so they are out of the way here.
      limits: {
        ...MeshChannelLimits.defaultValue(),
        anonymous: { ...LONG_ANONYMOUS },
        ...(features === undefined ? {} : { features }),
      },
    });
    const proxy = yield* darkeningProxy(b.url);
    return { identity, settings, b, proxy, entry: yield* entryFor(box, identity, proxy.url) };
  });

/**
 * The test clock, counting the keepalive sleeps pending on it: one per channel whose keepalive is
 * running, so a keepalive left behind by a closed channel shows.
 */
const countingClock = Effect.gen(function* () {
  const base = yield* Clock.Clock;
  let pending = 0;
  const clock: Clock.Clock = {
    currentTimeMillisUnsafe: () => base.currentTimeMillisUnsafe(),
    currentTimeMillis: base.currentTimeMillis,
    currentTimeNanosUnsafe: () => base.currentTimeNanosUnsafe(),
    currentTimeNanos: base.currentTimeNanos,
    monotonicTimeNanosUnsafe: () => base.monotonicTimeNanosUnsafe(),
    monotonicTimeNanos: base.monotonicTimeNanos,
    sleep: (duration) =>
      Duration.toMillis(duration) === MESH_KEEPALIVE_INTERVAL_MS
        ? Effect.suspend(() => {
            pending += 1;
            return base.sleep(duration).pipe(Effect.ensuring(Effect.sync(() => (pending -= 1))));
          })
        : base.sleep(duration),
  };
  return { clock, pending: () => pending };
});

const initiator = Effect.gen(function* () {
  const counting = yield* countingClock;
  const a = yield* linking(laptop).pipe(Effect.provideService(Clock.Clock, counting.clock));
  const seen: Array<{ readonly fingerprint: string; readonly url: string }> = [];
  yield* a.channels.routeFailures.pipe(
    Stream.runForEach((failure) => Effect.sync(() => seen.push(failure))),
    Effect.forkScoped,
  );
  yield* settle;
  const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
  const get = (fingerprint: string) =>
    Effect.promise(() =>
      meshFetch(`${meshOriginFor(fingerprint)}/.well-known/t3/environment`).then(
        (response) => response.status,
        () => 0,
      ),
    );
  return { a, seen, get, keepalivesRunning: counting.pending };
});

it("states the keepalive interval and miss limit a deployment relies on", () => {
  expect([MESH_KEEPALIVE_INTERVAL_MS, MESH_KEEPALIVE_MAX_MISSES]).toEqual([
    STATED_INTERVAL_MS,
    STATED_MAX_MISSES,
  ]);
});

it.effect("a dark route is reported once, after exactly the miss limit, then reopened fresh", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* machine();
      const i = yield* initiator;
      yield* i.a.channels.setRoutes(() => [m.entry]);
      expect(yield* i.get(m.entry.fingerprint)).toBe(200);
      m.proxy.setDark(true);
      // The first check sees the answer just read; each later one pings and hears nothing.
      const reportAt = (STATED_MAX_MISSES + 2) * STATED_INTERVAL_MS;
      yield* advance(reportAt - 1);
      expect(i.seen).toEqual([]);
      yield* advance(1);
      expect(i.seen).toEqual([
        { fingerprint: meshIdentityFingerprint(m.identity.publicKey), url: m.proxy.url },
      ]);
      // Reported once, and the channel is gone: the next request opens a new connection.
      yield* advance(10 * MESH_KEEPALIVE_INTERVAL_MS);
      expect(i.seen).toHaveLength(1);
      m.proxy.setDark(false);
      expect(m.proxy.connections()).toBe(1);
      expect(yield* i.get(m.entry.fingerprint)).toBe(200);
      expect(m.proxy.connections()).toBe(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a channel closed for another reason stops its keepalive and reports nothing", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* machine();
      const i = yield* initiator;
      yield* i.a.channels.setRoutes(() => [m.entry]);
      expect(yield* i.get(m.entry.fingerprint)).toBe(200);
      // The responder closes every channel when linking turns off there.
      const closed = Effect.promise(
        () =>
          new Promise<void>((resolve) => {
            for (const socket of m.proxy.sockets) socket.once("close", () => resolve());
          }),
      );
      expect(i.keepalivesRunning()).toBe(1);
      yield* m.settings.setLinking(false);
      yield* closed;
      yield* advance((STATED_MAX_MISSES + 2) * 4 * MESH_KEEPALIVE_INTERVAL_MS);
      expect(i.seen).toEqual([]);
      expect(i.keepalivesRunning()).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a responder that offers no keepalive is never sent one, so a dark route is never reported",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const m = yield* machine(0);
        const i = yield* initiator;
        yield* i.a.channels.setRoutes(() => [m.entry]);
        expect(yield* i.get(m.entry.fingerprint)).toBe(200);
        m.proxy.setDark(true);
        yield* advance((STATED_MAX_MISSES + 2) * 4 * MESH_KEEPALIVE_INTERVAL_MS);
        expect(i.seen).toEqual([]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("routes that fail while their reader is busy are all reported, none dropped", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const machines = [yield* machine(), yield* machine(), yield* machine()];
      const a = yield* linking(laptop);
      // A reader that holds the first report until every route has failed.
      const gate = yield* Deferred.make<void>();
      const seen: Array<string> = [];
      yield* a.channels.routeFailures.pipe(
        Stream.runForEach((failure) =>
          Effect.sync(() => seen.push(failure.url)).pipe(
            Effect.andThen(
              Effect.suspend(() => (seen.length === 1 ? Deferred.await(gate) : Effect.void)),
            ),
          ),
        ),
        Effect.forkScoped,
      );
      yield* settle;
      yield* a.channels.setRoutes(() => machines.map((m) => m.entry));
      const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
      for (const m of machines) {
        const status = yield* Effect.promise(() =>
          meshFetch(`${meshOriginFor(m.entry.fingerprint)}/.well-known/t3/environment`).then(
            (response) => response.status,
          ),
        );
        expect(status).toBe(200);
        m.proxy.setDark(true);
      }
      yield* advance((STATED_MAX_MISSES + 2) * MESH_KEEPALIVE_INTERVAL_MS);
      yield* Deferred.succeed(gate, undefined);
      yield* settle;
      expect(new Set(seen)).toEqual(new Set(machines.map((m) => m.proxy.url)));
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keepalives alone do not hold an idle channel open", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
      });
      const raw = yield* rawChannel(b.url, identity, box.environmentId);
      const channel = raw.channel;
      if (channel === undefined) return yield* Effect.die("no channel");
      const idle = MeshChannelLimits.defaultValue().anonymous.idleLimit;
      const step = Duration.millis(Duration.toMillis(idle) / 4);
      // A ping inside every quarter of the idle limit, each answered, for twice the limit.
      for (let index = 0; index < 8 && !raw.socket.destroyed; index += 1) {
        const answered = nextData(raw.socket);
        channel.ping(Uint8Array.of(0, 0, 0, 0, 0, 0, 0, index + 1));
        if (!(yield* answered)) break;
        yield* TestClock.adjust(step);
      }
      expect(yield* closesWithin(raw, SETTLE_MS)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
