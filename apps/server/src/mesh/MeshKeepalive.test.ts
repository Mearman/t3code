// @effect-diagnostics nodeBuiltinImport:off - A proxy that can go dark stands in for a dead route.
import * as NodeNet from "node:net";

import { NodeHttpServer } from "@effect/platform-node";
import { meshIdentityFingerprint } from "@t3tools/shared/mesh/identity";
import {
  MESH_KEEPALIVE_INTERVAL_MS,
  MESH_KEEPALIVE_MAX_MISSES,
} from "@t3tools/shared/mesh/keepalive";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/keys.testkit";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import { expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import {
  certified,
  entryFor,
  linking,
  meshSettings,
  rawChannel,
  serveMachine,
  tapTo,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import { MeshChannelLimits } from "./MeshChannelRoute.ts";
import { MeshKeepaliveSchedule } from "./MeshChannels.ts";
import { darkeningProxy } from "./MeshProxy.testkit.ts";

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
// The bounds a deployment relies on, stated apart from the constants so a looser one fails.
const STATED_INTERVAL_MS = 15_000;
const STATED_MAX_MISSES = 3;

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
 * A keepalive schedule the test steps by hand: each channel's check runs exactly when `tick` is
 * called, never on a clock. It records the interval each was given, and which are still running.
 */
const handSchedule = () => {
  const running = new Set<() => void>();
  const intervals: Array<number> = [];
  const idleWaiters: Array<() => void> = [];
  const schedule = (ms: number, tick: () => void) => {
    intervals.push(ms);
    running.add(tick);
    return () => {
      running.delete(tick);
      if (running.size === 0) for (const settle of idleWaiters.splice(0)) settle();
    };
  };
  return {
    schedule,
    intervals,
    running: () => running.size,
    /** Settles once no channel's check is running, as when the last channel has closed. */
    idle: () =>
      Effect.promise(
        () =>
          new Promise<void>((settle) => {
            if (running.size === 0) settle();
            else idleWaiters.push(settle);
          }),
      ),
    /** One check on every running channel, as one interval passing; a check may stop its own. */
    tick: () => {
      for (const check of running) check();
    },
  };
};

const initiator = Effect.gen(function* () {
  const ticks = handSchedule();
  const a = yield* linking(laptop).pipe(
    Effect.provideService(MeshKeepaliveSchedule, ticks.schedule),
  );
  const failures = yield* Queue.unbounded<{ readonly fingerprint: string; readonly url: string }>();
  yield* a.channels.routeFailures.pipe(
    Stream.runForEach((failure) => Queue.offer(failures, failure)),
    Effect.forkScoped,
  );
  const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
  const get = (fingerprint: string) =>
    Effect.promise(() =>
      meshFetch(`${meshOriginFor(fingerprint)}/.well-known/t3/environment`).then(
        (response) => response.status,
        () => 0,
      ),
    );
  return { a, ticks, failures, get };
});

it("states the keepalive interval and miss limit a deployment relies on", () => {
  expect([MESH_KEEPALIVE_INTERVAL_MS, MESH_KEEPALIVE_MAX_MISSES]).toEqual([
    STATED_INTERVAL_MS,
    STATED_MAX_MISSES,
  ]);
});

it.effect(
  "a dark route is reported once, after the miss limit, and the next request reopens it",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const m = yield* machine();
        const i = yield* initiator;
        yield* i.a.channels.setRoutes(() => [m.entry]);
        expect(yield* i.get(m.entry.fingerprint)).toBe(200);
        // Each channel's check runs at the stated interval.
        expect(i.ticks.intervals).toEqual([STATED_INTERVAL_MS]);
        m.proxy.setDark(true);
        // The first check sees the answer just read; each later one pings and hears nothing.
        for (let tick = 0; tick < STATED_MAX_MISSES + 1; tick += 1) i.ticks.tick();
        expect(i.ticks.running()).toBe(1);
        i.ticks.tick();
        // Reported, and its keepalive stopped with the channel.
        expect(yield* Queue.take(i.failures)).toEqual({
          fingerprint: meshIdentityFingerprint(m.identity.publicKey),
          url: m.proxy.url,
        });
        expect(i.ticks.running()).toBe(0);
        m.proxy.setDark(false);
        expect(m.proxy.connections()).toBe(1);
        expect(yield* i.get(m.entry.fingerprint)).toBe(200);
        expect(m.proxy.connections()).toBe(2);
        expect(yield* Queue.size(i.failures)).toBe(0);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a route that misses its keepalives is counted down, and requests fail over at once",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const m = yield* machine();
        const standby = yield* tapTo(m.b.url);
        const i = yield* initiator;
        const entry = yield* entryFor(box, m.identity, m.proxy.url, standby.url);
        yield* i.a.channels.setRoutes(() => [entry]);
        expect(yield* i.get(m.entry.fingerprint)).toBe(200);
        m.proxy.setDark(true);
        // The first check sees the answer just read; each later one pings and hears nothing.
        for (let tick = 0; tick < STATED_MAX_MISSES + 2; tick += 1) i.ticks.tick();
        expect(yield* Queue.take(i.failures)).toEqual({
          fingerprint: meshIdentityFingerprint(m.identity.publicKey),
          url: m.proxy.url,
        });
        // The next request opens a channel over the standby and never dials the dark address again.
        const dialled = m.proxy.connections();
        expect(yield* i.get(m.entry.fingerprint)).toBe(200);
        expect(m.proxy.connections()).toBe(dialled);
        expect(standby.sent.length).toBeGreaterThan(0);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a route whose channel misses its keepalives is tried again at once, though a dial to another failed",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const m = yield* machine();
        // Listed first, so a request dials it first; it takes no new connections.
        const refusing = yield* tapTo(m.b.url);
        refusing.cutNew(true);
        const i = yield* initiator;
        const entry = yield* entryFor(box, m.identity, refusing.url, m.proxy.url);
        yield* i.a.channels.setRoutes(() => [entry]);
        // The request's dial to the first address fails, and it opens over the second.
        expect(yield* i.get(m.entry.fingerprint)).toBe(200);
        expect(refusing.connections()).toBe(1);
        // A network change makes that one failure enough: the first route is down.
        yield* i.a.channels.networkChanged;
        // The open channel's route then misses its keepalives: every route is down, with the request's dial to the first route well inside a measuring interval.
        m.proxy.setDark(true);
        for (let tick = 0; tick < STATED_MAX_MISSES + 2; tick += 1) i.ticks.tick();
        expect((yield* Queue.take(i.failures)).url).toBe(m.proxy.url);
        // Its path comes back. A channel found dead was no failed dial, so the next request tries that route at once rather than waiting out the machine's pace.
        m.proxy.setDark(false);
        expect(yield* i.get(m.entry.fingerprint)).toBe(200);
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
      expect(i.ticks.running()).toBe(1);
      const sockets = [...m.proxy.sockets];
      const closed = Promise.all(
        sockets.map(
          (socket) => new Promise<void>((resolve) => socket.once("close", () => resolve())),
        ),
      );
      // The responder closes every channel when linking turns off there.
      yield* m.settings.setLinking(false);
      yield* Effect.promise(() => closed);
      // The initiator's channel closes, and its check stops with it.
      yield* i.ticks.idle();
      for (let tick = 0; tick < (STATED_MAX_MISSES + 2) * 4; tick += 1) i.ticks.tick();
      expect(yield* Queue.size(i.failures)).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a responder that offers no keepalive is never sent one, and runs no keepalive check",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const m = yield* machine(0);
        const i = yield* initiator;
        yield* i.a.channels.setRoutes(() => [m.entry]);
        expect(yield* i.get(m.entry.fingerprint)).toBe(200);
        expect(i.ticks.running()).toBe(0);
        m.proxy.setDark(true);
        for (let tick = 0; tick < (STATED_MAX_MISSES + 2) * 4; tick += 1) i.ticks.tick();
        expect(yield* Queue.size(i.failures)).toBe(0);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("routes that fail while their reader is busy are all reported, none dropped", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const machines = [yield* machine(), yield* machine(), yield* machine()];
      const ticks = handSchedule();
      const a = yield* linking(laptop).pipe(
        Effect.provideService(MeshKeepaliveSchedule, ticks.schedule),
      );
      // A reader that holds the first report until every route has failed.
      const gate = yield* Deferred.make<void>();
      const seen = yield* Queue.unbounded<string>();
      yield* a.channels.routeFailures.pipe(
        Stream.runForEach((failure) =>
          Queue.offer(seen, failure.url).pipe(
            Effect.andThen(Effect.suspend(() => Deferred.await(gate))),
          ),
        ),
        Effect.forkScoped,
      );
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
      for (let tick = 0; tick < STATED_MAX_MISSES + 2; tick += 1) ticks.tick();
      const first = yield* Queue.take(seen);
      yield* Deferred.succeed(gate, undefined);
      const rest = [yield* Queue.take(seen), yield* Queue.take(seen)];
      expect(new Set([first, ...rest])).toEqual(new Set(machines.map((m) => m.proxy.url)));
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("by default a dark route is reported on the layer's clock, at the stated interval", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* machine();
      const a = yield* linking(laptop);
      const failures = yield* Queue.unbounded<string>();
      yield* a.channels.routeFailures.pipe(
        Stream.runForEach((failure) => Queue.offer(failures, failure.url)),
        Effect.forkScoped,
      );
      yield* a.channels.setRoutes(() => [m.entry]);
      const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
      const status = yield* Effect.promise(() =>
        meshFetch(`${meshOriginFor(m.entry.fingerprint)}/.well-known/t3/environment`).then(
          (response) => response.status,
        ),
      );
      expect(status).toBe(200);
      m.proxy.setDark(true);
      // One check finds the answer just read, then one ping per check for the miss limit.
      const reportAt = (STATED_MAX_MISSES + 2) * STATED_INTERVAL_MS;
      yield* TestClock.adjust(Duration.millis(reportAt - 1));
      expect(yield* Queue.size(failures)).toBe(0);
      yield* TestClock.adjust(Duration.millis(1));
      expect(yield* Queue.take(failures)).toBe(m.proxy.url);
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
      yield* Effect.promise(() => raw.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
