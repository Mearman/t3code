import { NodeHttpServer } from "@effect/platform-node";
import { meshIdentityFingerprint, type MeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/keys.testkit";
import { MESH_MAX_STREAMS } from "@t3tools/shared/mesh/mux";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import {
  MESH_ROUTE_BUSY_LIMIT,
  MESH_ROUTE_DOWN_AFTER_FAILURES,
  MESH_ROUTE_DOWN_REPROBE_MS,
  MESH_ROUTE_MAX_CANDIDATES,
  MESH_ROUTE_PROBE_BURST,
  MESH_ROUTE_PROBE_INTERVAL_MS,
  MESH_ROUTE_PROBE_REFILL_MS,
  MESH_ROUTE_REPRICE_MS,
  MESH_ROUTE_SWITCH_DWELL_MS,
} from "@t3tools/shared/mesh/routes";
import { expect, it, vi } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as TestClock from "effect/testing/TestClock";

import * as PeerLinks from "../peer/PeerLinks.ts";
import { descriptorOf, layerLinkingEnvironment } from "../peer/PeerLinks.testkit.ts";
import {
  certified,
  concatenated,
  entryFor,
  exitWithin,
  holdEntered,
  serveMachine,
  settlesWithin,
  type Tap,
  tapTo,
  tlsTap,
  trust,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import * as MeshChannelRoute from "./MeshChannelRoute.ts";
import * as MeshChannels from "./MeshChannels.ts";

/**
 * The bounds these tests size their fixtures by, as a deployment relies on them. Fixtures never
 * read the constants themselves: a mutated bound would size a fixture by it (a million addresses is
 * a million listeners), so each is pinned here instead and its own tests then fail.
 */
const STATED = {
  rememberedAddresses: 4,
  maxCandidates: 16,
  maxMachines: 256,
  probeBurst: 4,
  probeTickMs: 10_000,
};

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
const other = descriptorOf("environment-other", "Other");

/**
 * Real time a measurement over an open channel waits in tests where that route goes dark, so it
 * fails quickly. Every other test keeps the production limit: under load a request inside a working
 * channel can take longer than this, which would count a working route down.
 */
const QUICK_PROBE_TIMEOUT = Duration.millis(500);
/** Real time a fiber or connection is given to settle once nothing should hold it. */
const SETTLE_MS = 5_000;

/** The dial deadline runs on the test clock too: a round's jump must not cut a real dial. */
const UNHURRIED_DIAL = Duration.days(1);

/**
 * What a handshake to any address costs here unless a test states that address's own: equal, so which route is cheaper never turns on a loaded machine's jitter, only on what a test sets.
 */
const HANDSHAKE_MS = 20;

/**
 * The machine that reaches others, measuring open channels within `probeTimeout`. Each handshake costs what `costs` holds for its address, set by the test. With `rounds: "test"` the layer runs no measuring round of its own, so only the test's calls to `probe` measure.
 */
const linkingWith = (
  probeTimeout: Duration.Duration,
  dialTimeout = UNHURRIED_DIAL,
  rounds: "layer" | "test" = "layer",
) => {
  const costs = new Map<string, number>();
  return Layer.build(
    Layer.fresh(
      layerLinkingEnvironment(laptop).pipe(
        Layer.provide(
          Layer.succeed(MeshChannels.MeshChannelTimings, {
            probeTimeout,
            dialTimeout,
          }),
        ),
        Layer.provide(
          Layer.succeed(
            MeshChannels.MeshHandshakeTimer,
            (url: string) => () => costs.get(url) ?? HANDSHAKE_MS,
          ),
        ),
        Layer.provide(
          rounds === "test" ? Layer.succeed(MeshChannels.MeshProbeTick, undefined) : Layer.empty,
        ),
      ),
    ),
  ).pipe(
    // The HTTP client the linking machine's services use, for calls a test makes as they would.
    Effect.flatMap((context) =>
      Layer.build(
        MeshChannels.layerHttpClient.pipe(Layer.provide(Layer.succeedContext(context))),
      ).pipe(Effect.map((client) => Context.merge(context, client))),
    ),
    Effect.map((context) => ({
      context,
      links: Context.get(context, PeerLinks.PeerLinks),
      channels: Context.get(context, MeshChannels.MeshChannels),
      costs,
    })),
  );
};
type Linking = Effect.Success<ReturnType<typeof linkingWith>>;

const ANONYMOUS = MeshChannelRoute.MeshChannelLimits.defaultValue().anonymous;
/**
 * Limits under which one channel outlives a test, so only this machine can end it: for properties
 * about what this machine closes, and those not about a channel's end at all.
 */
const LONG_LIVED = {
  anonymous: { ...ANONYMOUS, lifetime: Duration.hours(1), idleLimit: Duration.minutes(30) },
};

/**
 * The responder's handshake deadline runs on the test clock, so a round's jump would pass it while a dial the layer's own tick started is still on the real network. These tests are about routes.
 */
const UNHURRIED = { handshakeDeadline: Duration.days(1) };

/** A machine with the channel, and the machine that reaches it. */
const routedMachine = (
  limits?: Partial<typeof MeshChannelRoute.MeshChannelLimits.Service>,
  options: { readonly quickProbe?: boolean } = {},
) =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const b = yield* serveMachine({
      descriptor: withIdentity(box, identity),
      proof: identity,
      channel: certified(identity, box.environmentId),
      limits: { ...UNHURRIED, ...limits },
    });
    const probeTimeout =
      options.quickProbe === true
        ? QUICK_PROBE_TIMEOUT
        : MeshChannels.MeshChannelTimings.defaultValue().probeTimeout;
    return { identity, b, a: yield* linkingWith(probeTimeout) };
  });

/**
 * A machine and the one that reaches it on every production deadline, the dial's and the responder's handshake's: measuring handshakes there fail by deadline whenever the clock jumps past one. With `rounds: "test"` only the test's own calls to `probe` measure.
 */
const productionMachine = (features?: number, rounds: "layer" | "test" = "layer") =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const b = yield* serveMachine({
      descriptor: withIdentity(box, identity),
      proof: identity,
      channel: certified(identity, box.environmentId),
      limits: { ...LONG_LIVED, ...(features === undefined ? {} : { features }) },
    });
    const timings = MeshChannels.MeshChannelTimings.defaultValue();
    return {
      identity,
      b,
      a: yield* linkingWith(timings.probeTimeout, timings.dialTimeout, rounds),
    };
  });

/** One request to `identity`'s mesh origin, as link traffic makes it. */
const askThrough = (a: Linking, identity: MeshIdentityKeyPair) =>
  HttpClient.HttpClient.pipe(
    Effect.flatMap((client) =>
      client.execute(
        HttpClientRequest.get(
          `${meshOriginFor(meshIdentityFingerprint(identity.publicKey))}/.well-known/t3/environment`,
        ),
      ),
    ),
    Effect.map((response) => response.status),
    Effect.provide(a.context),
  );

/**
 * A request right after a channel ends may still pick it and fail with it, as a request riding a
 * closing connection does; the next one opens a new channel.
 */
const askAfterClose = (a: Linking, identity: MeshIdentityKeyPair) =>
  askThrough(a, identity).pipe(Effect.retry({ times: 1 }));

/** A request the machine answers only after `ms` on the test clock, so its stream stays open. */
const holdThrough = (a: Linking, identity: MeshIdentityKeyPair, ms: number, id: string) =>
  HttpClient.HttpClient.pipe(
    Effect.flatMap((client) =>
      client.execute(
        HttpClientRequest.get(
          `${meshOriginFor(meshIdentityFingerprint(identity.publicKey))}/test/hold?ms=${ms}&id=${id}`,
        ),
      ),
    ),
    Effect.map((response) => response.status),
    Effect.provide(a.context),
  );

/**
 * Whether one more request rides the first connection through `tap`, the channel opened first, with no other connection carrying its bytes. Re-pricing handshakes open and close others, so each still closing is let close first: its last bytes would otherwise read as carrying the request.
 */
const ridesFirstChannel = (a: Linking, identity: MeshIdentityKeyPair, tap: Tap) =>
  Effect.gen(function* () {
    for (let others = tap.open() - 1; others > 0; others--) {
      const closed = tap.nextClose();
      if (tap.open() <= 1) break;
      yield* settledWithin(closed, SETTLE_MS);
    }
    const before = tap.sentBy();
    expect(yield* askThrough(a, identity)).toBe(200);
    const after = tap.sentBy();
    const others = (counts: ReadonlyArray<number>) =>
      counts.slice(1, before.length).reduce((total, bytes) => total + bytes, 0);
    return (after[0] ?? 0) > (before[0] ?? 0) && others(after) === others(before);
  });

/** Measuring rounds that give an open route's price its full window of handshakes. */
const PRICING_ROUNDS = 3;

const bytesSent = (tap: { readonly sent: ReadonlyArray<Buffer> }) =>
  tap.sent.reduce((total, chunk) => total + chunk.length, 0);

/** Moves the clock one measuring interval on, then measures. */
const nextRound = (a: Linking) =>
  TestClock.adjust(Duration.millis(MESH_ROUTE_PROBE_INTERVAL_MS)).pipe(
    Effect.andThen(a.channels.probe),
  );

/** Whether `promise` settles, either way, within `ms` of real time. */
const settledWithin = (promise: Promise<unknown>, ms: number) =>
  Effect.promise(() =>
    settlesWithin(
      promise.then(
        () => true,
        () => true,
      ),
      ms,
      false,
    ),
  );

/** Closes every connection through `tap`, as when the machine ends its channel. */
const endChannel = (tap: Tap) =>
  Effect.gen(function* () {
    const closed = tap.nextClose();
    for (const socket of tap.sockets) socket.destroy();
    yield* settledWithin(closed, SETTLE_MS);
  });

it("states the bounds a deployment relies on", () => {
  expect({
    rememberedAddresses: MeshChannels.MESH_REMEMBERED_ADDRESSES,
    maxCandidates: MESH_ROUTE_MAX_CANDIDATES,
    maxMachines: MeshChannels.MESH_MAX_MACHINES,
    probeBurst: MESH_ROUTE_PROBE_BURST,
    probeTickMs: Duration.toMillis(MeshChannels.MESH_PROBE_TICK),
  }).toEqual(STATED);
});

it.effect("reopens a channel at the route that worked, not at one that failed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const dead = yield* tapTo(b.url);
      dead.goDark();
      const live = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, dead.url, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(dead.connections()).toBe(1);

      yield* endChannel(live);
      expect(yield* askAfterClose(a, identity)).toBe(200);
      expect(dead.connections()).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("reopens at the best route once the machine ends a channel at its lifetime", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // The idle limit is longer than the lifetime, so the lifetime is what ends the channel.
      const lifetime = ANONYMOUS.lifetime;
      // One clock jump crosses the lifetime, so the responder offers no keepalive to miss in it.
      const { identity, b, a } = yield* routedMachine({
        anonymous: { ...ANONYMOUS, idleLimit: Duration.times(lifetime, 2) },
        features: 0,
      });
      const dead = yield* tapTo(b.url);
      dead.goDark();
      const live = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, dead.url, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      const opened = live.connections();

      // At its lifetime the machine drains the channel and, with no stream open, closes it; the
      // next request opens a new channel at the route that works, not the one announced first.
      const closed = live.nextClose();
      yield* TestClock.adjust(lifetime);
      yield* Effect.promise(() => closed);
      yield* a.channels.probe;
      const deadBefore = dead.connections();
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(live.connections()).toBeGreaterThan(opened);
      expect(dead.connections()).toBe(deadBefore);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("measures the active route over its open channel, without another handshake", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // Long-lived, so the machine's idle limit does not end the channel between rounds.
      const { identity, b, a } = yield* routedMachine(LONG_LIVED);
      const live = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      // Its price first takes a full window of handshakes; after that only its channel is checked.
      for (let round = 0; round < PRICING_ROUNDS; round++) yield* nextRound(a);
      const priced = live.connections();
      const sent = bytesSent(live);
      // Rounds inside the re-pricing interval, which alone would handshake it again.
      const rounds =
        Math.floor(MESH_ROUTE_REPRICE_MS / MESH_ROUTE_PROBE_INTERVAL_MS) - PRICING_ROUNDS;
      for (let round = 0; round < rounds; round++) yield* nextRound(a);
      expect(live.connections()).toBe(priced);
      expect(bytesSent(live)).toBeGreaterThan(sent);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("prices the open route fully even while other routes take the whole budget", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED);
      const live = yield* tapTo(b.url);
      // As many other routes as the burst, all announced from the start, so each round has more
      // routes due than the budget earns.
      const others = yield* Effect.forEach(Array.from({ length: STATED.probeBurst }), () =>
        tapTo(b.url),
      );
      const entry = yield* entryFor(box, identity, live.url, ...others.map((tap) => tap.url));
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      // The open route reaches a full window of handshakes within that many rounds, and is
      // handshaken again once its price is older than the re-pricing interval.
      // The layer's own ticks may add a pricing handshake of their own, so this is a floor.
      for (let round = 0; round < PRICING_ROUNDS; round++) yield* nextRound(a);
      const priced = live.connections();
      expect(priced).toBeGreaterThanOrEqual(PRICING_ROUNDS);
      const repriceRounds = Math.ceil(MESH_ROUTE_REPRICE_MS / MESH_ROUTE_PROBE_INTERVAL_MS);
      for (let round = 0; round < repriceRounds; round++) yield* nextRound(a);
      expect(live.connections()).toBeGreaterThan(priced);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("spends the handshake budget on the other routes, not on the open channel's", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED);
      const live = yield* tapTo(b.url);
      const others = yield* Effect.forEach(Array.from({ length: STATED.probeBurst }), () =>
        tapTo(b.url),
      );
      const entry = yield* entryFor(box, identity, live.url, ...others.map((tap) => tap.url));
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      // The opening dial is its first sample; the rounds after give it the rest of its window.
      for (let round = 0; round < PRICING_ROUNDS - 1; round++) yield* nextRound(a);
      // Inside the re-pricing interval each round earns this many handshakes, every one spent on
      // the others; checking the open channel takes none, and opens nothing over its route.
      const earned = Math.floor(MESH_ROUTE_PROBE_INTERVAL_MS / MESH_ROUTE_PROBE_REFILL_MS);
      const dialled = () => others.reduce((total, tap) => total + tap.connections(), 0);
      const priced = live.connections();
      // The layer's own ticks may price it as early as its second tick, so of the rounds inside
      // the re-pricing interval, two fewer than it holds are safely clear of its next handshake.
      const rounds = Math.floor(MESH_ROUTE_REPRICE_MS / MESH_ROUTE_PROBE_INTERVAL_MS) - 2;
      expect(rounds).toBeGreaterThanOrEqual(2);
      const before = dialled();
      for (let round = 0; round < rounds; round++) yield* nextRound(a);
      // Over the window, exactly as earned: per round the layer's own ticks can split a share
      // between neighbours, but not the total. A check charged to the budget would take one.
      expect(dialled() - before).toBe(earned * rounds);
      expect(live.connections()).toBe(priced);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("stays on a route whose open channel answers slowly while its handshakes are quick", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED);
      // Both routes' handshakes cost the same, so only the slow answers could move it.
      const live = yield* tapTo(b.url);
      const other = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, live.url, other.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      // A request inside the open channel now takes far longer than any handshake, as on a busy
      // machine; both routes cost the same to reach, so nothing should move.
      live.slowOpen(60);
      const rounds = 4 * Math.ceil(MESH_ROUTE_SWITCH_DWELL_MS / MESH_ROUTE_PROBE_INTERVAL_MS);
      for (let round = 0; round < rounds; round++) {
        yield* nextRound(a);
        expect(yield* askThrough(a, identity)).toBe(200);
      }
      // Requests still ride the channel opened first: the route never moved.
      expect(yield* ridesFirstChannel(a, identity, live)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("measures the open channel's route by a handshake after a network change", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED);
      const live = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      yield* a.channels.networkChanged;
      // One handshake re-prices the route; the channel it opened is closed, and requests keep
      // riding the one already open.
      expect(live.connections()).toBe(2);
      const before = bytesSent(live);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(live.connections()).toBe(2);
      expect(bytesSent(live)).toBeGreaterThan(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("does not count a slow but working open channel down", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // Each chunk over this route takes longer than a quick probe allows, as under load.
      const slowMs = Duration.toMillis(QUICK_PROBE_TIMEOUT) + 200;
      const { identity, b, a } = yield* routedMachine(LONG_LIVED);
      const slow = yield* tapTo(b.url);
      slow.slowNew(slowMs);
      const entry = yield* entryFor(box, identity, slow.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      for (let round = 0; round < 2 * MESH_ROUTE_DOWN_AFTER_FAILURES; round++) {
        yield* nextRound(a);
      }
      // Its channel was never closed as down: requests still ride the one opened first.
      expect(yield* ridesFirstChannel(a, identity, slow)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("moves new requests off a route that stops carrying anything", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED, { quickProbe: true });
      const first = yield* tapTo(b.url);
      const second = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, first.url, second.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(bytesSent(first)).toBeGreaterThan(0);

      // Its network went away: the open connection stays up but nothing crosses it, and a request
      // already riding it would wait for ever.
      first.goDark();
      const swallowed = first.swallowed();
      const stuck = yield* Effect.forkChild(askThrough(a, identity));
      yield* Effect.promise(() => swallowed);
      for (let round = 0; round < MESH_ROUTE_DOWN_AFTER_FAILURES; round++) yield* nextRound(a);
      // Found down, its channel closes: the stuck request fails, and new ones take the other route.
      const ended = yield* exitWithin(stuck, SETTLE_MS);
      expect(Option.isSome(ended) && Exit.isFailure(ended.value)).toBe(true);
      const before = bytesSent(second);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(bytesSent(second)).toBeGreaterThan(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("fails a request stuck on the only route once that route is found down", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED, { quickProbe: true });
      const only = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, only.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);

      only.goDark();
      const swallowed = only.swallowed();
      const stuck = yield* Effect.forkChild(askThrough(a, identity));
      yield* Effect.promise(() => swallowed);
      for (let round = 0; round < MESH_ROUTE_DOWN_AFTER_FAILURES; round++) yield* nextRound(a);
      // Nothing replaced it, so its own channel is the one closed.
      const ended = yield* exitWithin(stuck, SETTLE_MS);
      expect(Option.isSome(ended) && Exit.isFailure(ended.value)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("lets a request in flight finish on the old route when a cheaper one takes over", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // No keepalive, whose pings a held reply would leave unanswered: only the chooser moves it.
      const { identity, b, a } = yield* routedMachine(
        { ...LONG_LIVED, features: 0 },
        { quickProbe: true },
      );
      // A handshake over the slow route costs this much more, so the fast one is clearly cheaper.
      const slow = yield* tapTo(b.url);
      const fast = yield* tapTo(b.url);
      a.costs.set(slow.url, 5 * HANDSHAKE_MS);
      let entries = [yield* entryFor(box, identity, slow.url)];
      yield* a.channels.setRoutes(() => entries);
      expect(yield* askThrough(a, identity)).toBe(200);
      // The slow route's price is settled first; the fast one is then priced one handshake short
      // of a full window, so it cannot take over yet.
      for (let round = 0; round < PRICING_ROUNDS; round++) yield* nextRound(a);
      entries = [yield* entryFor(box, identity, slow.url, fast.url)];
      for (let round = 0; round < PRICING_ROUNDS - 1; round++) yield* nextRound(a);
      const beforeSwitch = bytesSent(fast);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(bytesSent(fast)).toBe(beforeSwitch);

      // A request is held on the slow route while the fast one's last handshake makes it cheaper.
      slow.hold();
      const held = slow.held();
      const inFlight = yield* Effect.forkChild(askThrough(a, identity));
      yield* Effect.promise(() => held);
      yield* nextRound(a);
      const before = bytesSent(fast);
      slow.release();
      const ended = yield* exitWithin(inFlight, SETTLE_MS);
      expect(Option.isSome(ended) && Exit.isSuccess(ended.value) && ended.value.value).toBe(200);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(bytesSent(fast)).toBeGreaterThan(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("measures nothing for a machine no request has used lately", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // A responder offering no keepalive: the only traffic an idle channel carries is measuring.
      const { identity, b, a } = yield* routedMachine({ features: 0 });
      const live = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);

      yield* TestClock.adjust(MeshChannels.MESH_IN_USE_WINDOW);
      // Rounds run one at a time, so this waits out any the clock jump started while still in use.
      yield* a.channels.probe;
      const connections = live.connections();
      const sent = bytesSent(live);
      yield* nextRound(a);
      expect(live.connections()).toBe(connections);
      expect(bytesSent(live)).toBe(sent);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("never opens a channel for a machine with none open: only a request does", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const live = yield* tapTo(b.url);
      // The first dial is answered busy, so the request fails and no channel is open.
      live.answerBusy(1);
      const entry = yield* entryFor(box, identity, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(Exit.isFailure(yield* Effect.exit(askThrough(a, identity)))).toBe(true);

      // The route is measured with a handshake, and that channel is closed again at once.
      const closed = live.nextClose();
      yield* nextRound(a);
      expect(live.connections()).toBe(2);
      expect(yield* settledWithin(closed, SETTLE_MS)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keeps a standby that answered busy a few times, and fails over to it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(undefined, { quickProbe: true });
      const first = yield* tapTo(b.url);
      const standby = yield* tapTo(b.url);
      standby.answerBusy(MESH_ROUTE_BUSY_LIMIT);
      const entry = yield* entryFor(box, identity, first.url, standby.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      // Busy, busy, then a completed handshake: the standby works. Counted down, it would not be
      // measured again within its wait, and the last handshake would never be made.
      for (let round = 0; round <= MESH_ROUTE_BUSY_LIMIT; round++) yield* nextRound(a);
      expect(standby.busyAnswers()).toBe(MESH_ROUTE_BUSY_LIMIT);
      expect(standby.connections()).toBe(MESH_ROUTE_BUSY_LIMIT + 1);

      first.goDark();
      for (let round = 0; round < MESH_ROUTE_DOWN_AFTER_FAILURES; round++) yield* nextRound(a);
      const before = bytesSent(standby);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(bytesSent(standby)).toBeGreaterThan(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("leaves an address a host took over that answers busy, within a bounded count", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const taken = yield* tapTo(b.url);
      const second = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, taken.url, second.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);

      // Another host now holds the address: connections drop and every new one is answered busy.
      taken.answerBusy();
      yield* endChannel(taken);
      const requests = 4 * (MESH_ROUTE_BUSY_LIMIT + MESH_ROUTE_DOWN_AFTER_FAILURES);
      for (let request = 0; request < requests; request++) {
        expect(yield* askAfterClose(a, identity)).toBe(200);
      }
      expect(taken.busyAnswers()).toBeLessThanOrEqual(
        MESH_ROUTE_BUSY_LIMIT + MESH_ROUTE_DOWN_AFTER_FAILURES,
      );
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("fails over when the active address goes dark and answers new connections busy", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED, { quickProbe: true });
      const taken = yield* tapTo(b.url);
      const second = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, taken.url, second.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);

      taken.goDark();
      taken.answerBusy();
      const swallowed = taken.swallowed();
      const stuck = yield* Effect.forkChild(askThrough(a, identity));
      yield* Effect.promise(() => swallowed);
      for (let round = 0; round < MESH_ROUTE_DOWN_AFTER_FAILURES; round++) yield* nextRound(a);
      const ended = yield* exitWithin(stuck, SETTLE_MS);
      expect(Option.isSome(ended)).toBe(true);
      expect(yield* askThrough(a, identity)).toBe(200);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("dials a route that is down again only once its wait has passed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const dark = yield* tapTo(b.url);
      dark.goDark();
      const entry = yield* entryFor(box, identity, dark.url);
      yield* a.channels.setRoutes(() => [entry]);
      for (let request = 0; request < 5 * MESH_ROUTE_DOWN_AFTER_FAILURES; request++) {
        expect(Exit.isFailure(yield* Effect.exit(askThrough(a, identity)))).toBe(true);
      }
      expect(dark.connections()).toBe(MESH_ROUTE_DOWN_AFTER_FAILURES);
      yield* TestClock.adjust(Duration.millis(MESH_ROUTE_DOWN_REPROBE_MS));
      yield* Effect.exit(askThrough(a, identity));
      expect(dark.connections()).toBe(MESH_ROUTE_DOWN_AFTER_FAILURES + 1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("counts an address that proves another identity as down", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const wrong = generateMeshIdentityKeyPair();
      const c = yield* serveMachine({
        descriptor: withIdentity(other, wrong),
        proof: wrong,
        channel: certified(wrong, other.environmentId),
        limits: UNHURRIED,
      });
      const impostor = yield* tapTo(c.url);
      const live = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, impostor.url, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      // Measured until it is down, then left for its wait, which these rounds do not reach.
      const rounds = Math.floor(MESH_ROUTE_DOWN_REPROBE_MS / MESH_ROUTE_PROBE_INTERVAL_MS) - 1;
      for (let round = 0; round < rounds; round++) yield* nextRound(a);
      expect(impostor.connections()).toBe(MESH_ROUTE_DOWN_AFTER_FAILURES);
      expect(concatenated(impostor.sent)).not.toContain("/.well-known/t3/environment");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("moves to a route a network change brought, without waiting out the old one", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(undefined, { quickProbe: true });
      const wifi = yield* tapTo(b.url);
      const ethernet = yield* tapTo(b.url);
      let entries = [yield* entryFor(box, identity, wifi.url)];
      yield* a.channels.setRoutes(() => entries);
      expect(yield* askThrough(a, identity)).toBe(200);

      // The Wi-Fi went down and a cable came up; the machine now announces the new address too.
      wifi.goDark();
      entries = [yield* entryFor(box, identity, wifi.url, ethernet.url)];
      yield* a.channels.networkChanged;
      const before = bytesSent(ethernet);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(bytesSent(ethernet)).toBeGreaterThan(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("re-routing sends no pairing code or token outside the channel", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(undefined, { quickProbe: true });
      const first = yield* tapTo(b.url);
      const second = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, first.url, second.url);
      const { code } = yield* trust(a, entry, b);
      first.goDark();
      yield* a.channels.networkChanged;

      const resolved = yield* a.links.resolve(box.environmentId).pipe(Effect.provide(a.context));
      const client = yield* HttpClient.HttpClient.pipe(Effect.provide(a.context));
      yield* client.execute(
        HttpClientRequest.get(`${resolved.url}/.well-known/t3/environment`).pipe(
          HttpClientRequest.bearerToken(resolved.token),
        ),
      );
      expect(yield* Ref.get(b.bearers)).toContain(`Bearer ${resolved.token}`);

      const wire = concatenated([
        ...first.sent,
        ...first.received,
        ...second.sent,
        ...second.received,
      ]);
      expect(bytesSent(second)).toBeGreaterThan(0);
      expect(wire).not.toContain(code);
      expect(wire).not.toContain(resolved.token);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("measures a machine's routes within its budget, however often networks change", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const live = yield* tapTo(b.url);
      const dark = yield* Effect.forEach(Array.from({ length: STATED.maxCandidates * 2 }), () =>
        tapTo(b.url),
      );
      for (const tap of dark) tap.goDark();
      const entry = yield* entryFor(box, identity, live.url, ...dark.map((tap) => tap.url));
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);

      for (let change = 0; change < STATED.maxCandidates * 4; change++) {
        yield* a.channels.networkChanged;
      }
      const dialled = dark.reduce((total, tap) => total + tap.connections(), 0);
      expect(dialled).toBeGreaterThan(0);
      expect(dialled).toBeLessThanOrEqual(STATED.probeBurst);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("reaches a machine at an address its link keeps, with nothing announced", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const tap = yield* tapTo(b.url);
      yield* a.channels.remember({
        environmentId: box.environmentId,
        identityKey: Base64Url.encode(identity.publicKey),
        urls: [tap.url],
      });
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(bytesSent(tap)).toBeGreaterThan(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("forgets a machine with its link, and dials nothing for it after", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const tap = yield* tapTo(b.url);
      const identityKey = Base64Url.encode(identity.publicKey);
      yield* a.channels.remember({
        environmentId: box.environmentId,
        identityKey,
        urls: [tap.url],
      });
      expect(yield* askThrough(a, identity)).toBe(200);
      yield* a.channels.forget(identityKey);
      const connections = tap.connections();
      expect(Exit.isFailure(yield* Effect.exit(askThrough(a, identity)))).toBe(true);
      expect(tap.connections()).toBe(connections);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keeps routing state for a bounded number of machines, dropping idle ones first", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const a = yield* linkingWith(MeshChannels.MeshChannelTimings.defaultValue().probeTimeout);
      const dark = yield* tapTo("http://127.0.0.1:9/");
      dark.goDark();
      const remember = (identity: MeshIdentityKeyPair) =>
        a.channels.remember({
          environmentId: box.environmentId,
          identityKey: Base64Url.encode(identity.publicKey),
          urls: [dark.url],
        });
      // A machine dialled until its only route is down is not dialled again while it waits.
      const first = generateMeshIdentityKeyPair();
      yield* remember(first);
      for (let request = 0; request <= MESH_ROUTE_DOWN_AFTER_FAILURES; request++) {
        yield* Effect.exit(askThrough(a, first));
      }
      expect(dark.connections()).toBe(MESH_ROUTE_DOWN_AFTER_FAILURES);
      // As many other machines again as are kept: the first, idle and least recently used, goes.
      for (let machine = 0; machine < STATED.maxMachines; machine++) {
        const identity = generateMeshIdentityKeyPair();
        yield* remember(identity);
        yield* Effect.exit(askThrough(a, identity));
      }
      const before = dark.connections();
      yield* Effect.exit(askThrough(a, first));
      expect(dark.connections()).toBe(before + 1);
    }),
  ),
);

it.effect("measures a machine again once a request uses it after its window lapsed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // Long-lived and without keepalive, so only measuring can find the route below dark.
      const { identity, b, a } = yield* routedMachine(
        { ...LONG_LIVED, features: 0 },
        { quickProbe: true },
      );
      const live = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      yield* TestClock.adjust(MeshChannels.MESH_IN_USE_WINDOW);
      yield* a.channels.probe;
      // A request puts it back in use; then its route goes dark under the open channel.
      expect(yield* askThrough(a, identity)).toBe(200);
      live.goDark();
      // Measured again, the route is found down and its channel closed.
      const closed = live.nextClose();
      for (let round = 0; round < MESH_ROUTE_DOWN_AFTER_FAILURES; round++) yield* nextRound(a);
      expect(yield* settledWithin(closed, SETTLE_MS)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keeps reaching a machine at an address that worked after its announcement lapses", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const tap = yield* tapTo(b.url);
      let entries = [yield* entryFor(box, identity, tap.url)];
      yield* a.channels.setRoutes(() => entries);
      expect(yield* askThrough(a, identity)).toBe(200);

      // Discovery forgets it, and its channel ends; the address that worked is still a route.
      entries = [];
      yield* endChannel(tap);
      expect(yield* askAfterClose(a, identity)).toBe(200);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keeps only the latest addresses that worked once their announcements lapse", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const taps = yield* Effect.forEach(
        Array.from({ length: STATED.rememberedAddresses + 1 }),
        () => tapTo(b.url),
      );
      let entries: ReadonlyArray<Effect.Success<ReturnType<typeof entryFor>>> = [];
      yield* a.channels.setRoutes(() => entries);
      // Each address in turn is the only one announced and works; the one before it goes dark.
      for (const [index, tap] of taps.entries()) {
        entries = [yield* entryFor(box, identity, tap.url)];
        expect(yield* askAfterClose(a, identity)).toBe(200);
        const previous = taps[index - 1];
        if (previous !== undefined) previous.goDark();
        yield* endChannel(tap);
        tap.goDark();
      }
      entries = [];
      const oldest = taps[0];
      if (oldest === undefined) return yield* Effect.die("no taps");
      const before = oldest.connections();
      yield* TestClock.adjust(Duration.millis(MESH_ROUTE_DOWN_REPROBE_MS));
      yield* Effect.exit(askThrough(a, identity));
      expect(oldest.connections()).toBe(before);
      expect(taps.slice(1).some((tap) => tap.connections() > 1)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keeps a working channel open when its address lapses and newer ones work", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED);
      const first = yield* tapTo(b.url);
      const newer = yield* Effect.forEach(Array.from({ length: STATED.rememberedAddresses }), () =>
        tapTo(b.url),
      );
      let entries = [yield* entryFor(box, identity, first.url)];
      yield* a.channels.setRoutes(() => entries);
      expect(yield* askThrough(a, identity)).toBe(200);
      // Its price is settled first, so no pricing handshake of its own puts it back among the
      // addresses that worked while the newer ones are measured.
      for (let round = 0; round < PRICING_ROUNDS; round++) yield* nextRound(a);

      // The first address is no longer announced, and as many newer ones complete handshakes as are
      // remembered, so only the open channel still names it.
      entries = [yield* entryFor(box, identity, ...newer.map((tap) => tap.url))];
      // Rounds until every newer address has completed a handshake, so they fill the remembered
      // list and only the open channel still names the first address.
      for (let round = 0; round < 10 && newer.some((tap) => tap.connections() === 0); round++) {
        yield* nextRound(a);
      }
      expect(newer.every((tap) => tap.connections() > 0)).toBe(true);
      const before = bytesSent(first);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(bytesSent(first)).toBeGreaterThan(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("reuses the open channel when the chosen route fails, instead of opening another", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine({ ...LONG_LIVED, features: 0 });
      // Two routes of equal cost, both priced by a full window: requests stay on the first.
      const first = yield* tapTo(b.url);
      const other = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, first.url, other.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      for (let round = 0; round < PRICING_ROUNDS; round++) yield* nextRound(a);
      // Handshakes over the first route get much dearer. Its second dear re-pricing makes the other route the choice; that route goes dark as that handshake starts, so nothing measures it working again and the next request's dial there fails.
      a.costs.set(first.url, 10 * HANDSHAKE_MS);
      let slow = 0;
      first.onConnection(() => {
        slow += 1;
        if (slow === 2) other.goDark();
      });
      // Read through a call: the count changes in the callback, out of the loop's sight.
      const slowHandshakes = () => slow;
      const rounds = 3 * Math.ceil(MESH_ROUTE_REPRICE_MS / MESH_ROUTE_PROBE_INTERVAL_MS);
      for (let round = 0; round < rounds && slowHandshakes() < 2; round++) yield* nextRound(a);
      expect(slowHandshakes()).toBe(2);
      // The next request dials the chosen route, fails, and is answered on the channel already
      // open, not over a second channel to the first route.
      const opened = first.connections();
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(first.connections()).toBe(opened);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keeps measuring after a route source throws", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const first = yield* tapTo(b.url);
      const second = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, first.url, second.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);

      yield* a.channels.setRoutes(() => {
        throw new Error("The route source failed.");
      });
      yield* nextRound(a);
      yield* a.channels.setRoutes(() => [entry]);
      const before = second.connections();
      yield* nextRound(a);
      expect(second.connections()).toBeGreaterThan(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keeps measuring when the wall clock steps back", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const first = yield* tapTo(b.url);
      const second = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, first.url, second.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      yield* nextRound(a);
      const before = second.connections();

      yield* TestClock.setTime((yield* Clock.currentTimeMillis) - Duration.toMillis("1 hour"));
      yield* nextRound(a);
      expect(second.connections()).toBeGreaterThan(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a request in flight when its channel drains finishes there, and the route stays", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // No keepalive, whose answers the clock's steps would outrun: only the drain ends anything.
      const limits = { anonymous: { ...ANONYMOUS, idleLimit: Duration.minutes(30) }, features: 0 };
      const { identity, b, a } = yield* routedMachine(limits);
      // The standby is slower, so a drain read as a dead route would move requests to it.
      const best = yield* tapTo(b.url);
      const standby = yield* tapTo(b.url);
      a.costs.set(standby.url, 5 * HANDSHAKE_MS);
      const entry = yield* entryFor(box, identity, best.url, standby.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);

      // Answered after the lifetime but within its grace, so it is open when the drain comes.
      const answerAt = Duration.toMillis(Duration.sum(ANONYMOUS.lifetime, Duration.seconds(10)));
      const entered = holdEntered("drain");
      const held = yield* Effect.forkChild(holdThrough(a, identity, answerAt, "drain"));
      yield* Effect.promise(() => entered);
      // The clock moves a measuring tick at a time, each round settled, so the route was checked
      // just before the drain: one counted down would still be waiting out its reprobe after it.
      const tick = Duration.millis(MESH_ROUTE_PROBE_INTERVAL_MS / 3);
      for (let elapsed = 0; elapsed < answerAt; elapsed += Duration.toMillis(tick)) {
        yield* TestClock.adjust(tick);
        yield* a.channels.probe;
      }
      const ended = yield* exitWithin(held, SETTLE_MS);
      expect(Option.isSome(ended) && Exit.isSuccess(ended.value) && ended.value.value).toBe(200);

      // The next request opens a new channel at the same route, not at the standby.
      const opened = best.connections();
      const standbyOpened = standby.connections();
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(best.connections()).toBe(opened + 1);
      expect(standby.connections()).toBe(standbyOpened);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("only a request's dial spends a resumption ticket, never a measurement", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED);
      const first = yield* tapTo(b.url);
      const second = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, first.url, second.url);
      yield* trust(a, entry, b);
      // A request with the link's credential moves its channel to the authenticated pool, which
      // hands this machine a ticket for its next channel.
      const resolved = yield* a.links.resolve(box.environmentId).pipe(Effect.provide(a.context));
      const client = yield* HttpClient.HttpClient.pipe(Effect.provide(a.context));
      const authenticated = yield* client.execute(
        HttpClientRequest.get(`${resolved.url}/test/authenticated`).pipe(
          HttpClientRequest.bearerToken(resolved.token),
        ),
      );
      expect(authenticated.status).toBe(200);
      // Measuring handshakes go to both addresses, the one that earned the ticket included, while
      // its route is priced: none presents it.
      const measuredFirst = first.connections();
      const sentFirst = first.sent.length;
      for (let round = 0; round < PRICING_ROUNDS; round++) yield* nextRound(a);
      expect(first.connections()).toBeGreaterThan(measuredFirst);
      expect(concatenated(first.sent.slice(sentFirst))).not.toContain("t3-mesh-ticket");
      expect(concatenated(second.sent)).not.toContain("t3-mesh-ticket");

      // The channel ends; the request that reopens it presents the ticket the measurements left.
      const sent = first.sent.length;
      yield* endChannel(first);
      expect(yield* askAfterClose(a, identity)).toBe(200);
      expect(concatenated(first.sent.slice(sent))).toContain("t3-mesh-ticket");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("presents a ticket only at the address that earned it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED, { quickProbe: true });
      const first = yield* tapTo(b.url);
      const second = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, first.url, second.url);
      yield* trust(a, entry, b);
      // Promoted by the link's credential, the channel hands this machine its ticket.
      const resolved = yield* a.links.resolve(box.environmentId).pipe(Effect.provide(a.context));
      const client = yield* HttpClient.HttpClient.pipe(Effect.provide(a.context));
      const authenticated = yield* client.execute(
        HttpClientRequest.get(`${resolved.url}/test/authenticated`).pipe(
          HttpClientRequest.bearerToken(resolved.token),
        ),
      );
      expect(authenticated.status).toBe(200);
      // The address that earned it stops answering and its checks find it down, so the next request
      // dials only the other address, which another host could hold: it is offered no ticket.
      first.goDark();
      for (let round = 0; round <= MESH_ROUTE_DOWN_AFTER_FAILURES; round++) yield* nextRound(a);
      const dialsFirst = first.connections();
      const sentSecond = second.sent.length;
      expect(yield* askAfterClose(a, identity)).toBe(200);
      expect(first.connections()).toBe(dialsFirst);
      expect(concatenated(second.sent.slice(sentSecond))).toContain("Upgrade");
      expect(concatenated(second.sent.slice(sentSecond))).not.toContain("t3-mesh-ticket");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** Ends every connection through a TLS tap, as when the machine ends its channel there. */
const endTlsChannel = (tap: Effect.Success<ReturnType<typeof tlsTap>>) =>
  Effect.gen(function* () {
    const sockets = [...tap.sockets];
    const closed = Promise.all(
      sockets.map((socket) => new Promise<void>((settle) => socket.once("close", () => settle()))),
    );
    for (const socket of sockets) socket.destroy();
    yield* settledWithin(closed, SETTLE_MS);
  });

it.effect(
  "offers a ticket given back by a dial that never went out on the next, before any wait",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { identity, b, a } = yield* routedMachine(LONG_LIVED);
        // An https route, where a dial whose TLS fails has connected but sent nothing: that keeps the address listening throughout, with no port another process could take meanwhile.
        const first = yield* tlsTap(b.url);
        const second = yield* tapTo(b.url);
        const entry = yield* entryFor(box, identity, first.url, second.url);
        yield* trust(a, entry, b);
        const resolved = yield* a.links.resolve(box.environmentId).pipe(Effect.provide(a.context));
        const client = yield* HttpClient.HttpClient.pipe(Effect.provide(a.context));
        const authenticated = yield* client.execute(
          HttpClientRequest.get(`${resolved.url}/test/authenticated`).pipe(
            HttpClientRequest.bearerToken(resolved.token),
          ),
        );
        expect(authenticated.status).toBe(200);
        // The ticket notice has crossed once a second request on the channel is answered.
        expect(yield* askThrough(a, identity)).toBe(200);
        // The address that earned the ticket fails TLS on new connections and its channel ends: the request that reopens dials it with the ticket, which never goes out, then the other.
        first.state.breaking = true;
        yield* endTlsChannel(first);
        expect(yield* askAfterClose(a, identity)).toBe(200);
        // One failure is short of a down route, so with no clock moved the next dial there is an ordinary one, not a last resort, and it carries the ticket the failed dial gave back.
        first.state.breaking = false;
        const upgradesFirst = first.upgrades.length;
        second.goDark();
        yield* endChannel(second);
        expect(yield* askAfterClose(a, identity)).toBe(200);
        expect(first.upgrades.slice(upgradesFirst).join("")).toContain("t3-mesh-ticket");
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "closes a measuring channel on the route a request opened meanwhile, keeping the request's",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { identity, b, a } = yield* routedMachine(LONG_LIVED);
        const only = yield* tapTo(b.url);
        const entry = yield* entryFor(box, identity, only.url);
        yield* a.channels.setRoutes(() => [entry]);
        expect(yield* askThrough(a, identity)).toBe(200);
        // The machine closes the channel; it is still in use, so its route is measured next round.
        yield* endChannel(only);
        // That measurement's handshake gets no answer until released, and connections after it do.
        only.holdNext();
        let measuring: (() => void) | undefined;
        const measured = new Promise<void>((started) => {
          measuring = started;
        });
        only.onConnection(() => measuring?.());
        const round = yield* Effect.forkChild(nextRound(a));
        yield* Effect.promise(() => measured);
        // A request opens its own channel on the same route while the measurement is still out.
        expect(yield* askThrough(a, identity)).toBe(200);
        const requestConnection = only.sentBy().length - 1;
        only.release();
        yield* Fiber.join(round);
        // The measurement's channel was closed, not adopted, so requests stay on the request's.
        const before = only.sentBy();
        expect(yield* askThrough(a, identity)).toBe(200);
        const after = only.sentBy();
        expect((after[requestConnection] ?? 0) - (before[requestConnection] ?? 0)).toBeGreaterThan(
          0,
        );
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a channel carrying its full share of streams is not counted down by its check", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED);
      const live = yield* tapTo(b.url);
      const other = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, live.url, other.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      // As many requests held open as a channel takes streams, each answered long after the
      // rounds, so the check finds no stream free.
      const held: Array<Fiber.Fiber<number, unknown>> = [];
      for (let index = 0; index < MESH_MAX_STREAMS; index++) {
        const entered = holdEntered(`full-${index}`);
        held.push(yield* Effect.forkChild(holdThrough(a, identity, 600_000, `full-${index}`)));
        yield* Effect.promise(() => entered);
      }
      for (let round = 0; round < 2 * MESH_ROUTE_DOWN_AFTER_FAILURES; round++) yield* nextRound(a);
      const first = held[0];
      if (first === undefined) return yield* Effect.die("no requests");
      // Still in flight: the channel it rides was not closed as a route found down.
      expect(Option.isNone(yield* exitWithin(first, 1_000))).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/**
 * How long the address of an open channel goes without answering new connections in these tests.
 */
const HANDSHAKES_UNANSWERED_MS = 5 * 60_000;
/** Test-clock steps short of every deadline, each given real time for the network to answer in. */
const STEP_MS = 2_000;

/**
 * Steps the clock on while new connections to `tap` go unanswered, as a responder with no handshake
 * slot free or a path dropping new flows; the channel already open there is untouched. Each step
 * waits for `held` a little real time; true if it was still running after every step.
 */
const outlivesUnansweredHandshakes = (tap: Tap, held: Fiber.Fiber<number, unknown>) =>
  Effect.gen(function* () {
    const before = tap.connections();
    tap.slowNew(10 * HANDSHAKES_UNANSWERED_MS);
    for (let elapsed = 0; elapsed < HANDSHAKES_UNANSWERED_MS; elapsed += STEP_MS) {
      yield* TestClock.adjust(Duration.millis(STEP_MS));
      if (Option.isSome(yield* exitWithin(held, 30))) return false;
    }
    // Measuring went on and its handshakes went unanswered, so the test met the case it names.
    expect(tap.connections() - before).toBeGreaterThanOrEqual(MESH_ROUTE_DOWN_AFTER_FAILURES);
    return true;
  });

it.effect.each([
  { label: "with keepalives", features: undefined },
  { label: "without keepalives", features: 0 },
] as const)(
  "keeps a working channel whose address stops answering new handshakes, $label",
  ({ label, features }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const { identity, b, a } = yield* productionMachine(features);
        const live = yield* tapTo(b.url);
        const entry = yield* entryFor(box, identity, live.url);
        yield* a.channels.setRoutes(() => [entry]);
        expect(yield* askThrough(a, identity)).toBe(200);
        for (let round = 0; round < PRICING_ROUNDS; round++) yield* nextRound(a);
        const entered = holdEntered(`unanswered-${label}`);
        const held = yield* Effect.forkChild(
          holdThrough(a, identity, 10 * HANDSHAKES_UNANSWERED_MS, `unanswered-${label}`),
        );
        yield* Effect.promise(() => entered);
        // Its in-channel check answers, which a failed handshake to the address cannot outweigh.
        expect(yield* outlivesUnansweredHandshakes(live, held)).toBe(true);
        expect(yield* ridesFirstChannel(a, identity, live)).toBe(true);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("keeps a full channel with keepalives whose address stops answering new handshakes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* productionMachine();
      const live = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      for (let round = 0; round < PRICING_ROUNDS; round++) yield* nextRound(a);
      // No stream is free for the in-channel check, so the keepalives answered show it works.
      const held: Array<Fiber.Fiber<number, unknown>> = [];
      for (let index = 0; index < MESH_MAX_STREAMS; index++) {
        const entered = holdEntered(`kept-${index}`);
        held.push(
          yield* Effect.forkChild(
            holdThrough(a, identity, 10 * HANDSHAKES_UNANSWERED_MS, `kept-${index}`),
          ),
        );
        yield* Effect.promise(() => entered);
      }
      const first = held[0];
      if (first === undefined) return yield* Effect.die("no requests");
      expect(yield* outlivesUnansweredHandshakes(live, first)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("fails the requests on a full channel without keepalives once its route goes dark", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* productionMachine(0);
      const only = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, only.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      for (let round = 0; round < PRICING_ROUNDS; round++) yield* nextRound(a);
      const held: Array<Fiber.Fiber<number, unknown>> = [];
      for (let index = 0; index < MESH_MAX_STREAMS; index++) {
        const entered = holdEntered(`dark-full-${index}`);
        held.push(
          yield* Effect.forkChild(holdThrough(a, identity, 6_000_000, `dark-full-${index}`)),
        );
        yield* Effect.promise(() => entered);
      }
      // Nothing can show this channel alive: no stream is free for its check and it has no
      // keepalives, so failed handshakes to its address count, and it fails rather than hangs.
      only.goDark();
      const first = held[0];
      if (first === undefined) return yield* Effect.die("no requests");
      const rounds = Math.ceil(MESH_ROUTE_REPRICE_MS / MESH_ROUTE_PROBE_INTERVAL_MS) + 1;
      let ended = false;
      for (let round = 0; round < rounds && !ended; round++) {
        yield* nextRound(a);
        ended = Option.isSome(yield* exitWithin(first, 300));
      }
      expect(ended).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("says a machine whose every route is down did not answer, not that none was heard", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const dark = yield* tapTo(b.url);
      dark.goDark();
      const entry = yield* entryFor(box, identity, dark.url);
      yield* a.channels.setRoutes(() => [entry]);
      const fingerprint = meshIdentityFingerprint(identity.publicKey);
      const messages: Array<string> = [];
      for (let attempt = 0; attempt <= MESH_ROUTE_DOWN_AFTER_FAILURES; attempt++) {
        messages.push((yield* Effect.flip(a.channels.open(fingerprint, "Box"))).message);
      }
      for (const message of messages) expect(message).toContain("did not answer");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("closes a channel retiring over a route found down, failing what is left on it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // No keepalive, which would close the dark channel itself: only the chooser's close can.
      const { identity, b, a } = yield* routedMachine(
        { ...LONG_LIVED, features: 0 },
        { quickProbe: true },
      );
      const slow = yield* tapTo(b.url);
      const fast = yield* tapTo(b.url);
      a.costs.set(slow.url, 5 * HANDSHAKE_MS);
      let entries = [yield* entryFor(box, identity, slow.url)];
      yield* a.channels.setRoutes(() => entries);
      expect(yield* askThrough(a, identity)).toBe(200);
      // A request stays in flight on the slow route while a cheaper one takes over, so the slow
      // channel retires; then the slow route goes dark under it.
      const entered = holdEntered("retire");
      const stuck = yield* Effect.forkChild(holdThrough(a, identity, 600_000, "retire"));
      yield* Effect.promise(() => entered);
      entries = [yield* entryFor(box, identity, slow.url, fast.url)];
      for (let round = 0; round < 3; round++) {
        yield* TestClock.adjust(Duration.millis(MESH_ROUTE_SWITCH_DWELL_MS));
        yield* a.channels.probe;
      }
      expect(yield* askThrough(a, identity)).toBe(200);
      slow.goDark();
      for (let round = 0; round < 2 * MESH_ROUTE_DOWN_AFTER_FAILURES; round++) {
        yield* TestClock.adjust(Duration.millis(MESH_ROUTE_DOWN_REPROBE_MS));
        yield* a.channels.probe;
      }
      const ended = yield* exitWithin(stuck, SETTLE_MS);
      expect(Option.isSome(ended) && Exit.isFailure(ended.value)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("re-prices the open route with a channel it then closes, keeping the open one", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine(LONG_LIVED);
      const live = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      // Past the re-pricing interval the open route is handshaken again over a second channel.
      const rounds = Math.ceil(MESH_ROUTE_REPRICE_MS / MESH_ROUTE_PROBE_INTERVAL_MS) + 1;
      for (let round = 0; round < rounds; round++) yield* nextRound(a);
      expect(live.connections()).toBeGreaterThan(1);
      // The re-pricing channel was closed, not adopted, once it said what it says on opening.
      for (let wait = 0; live.open() > 1 && wait < 4; wait++) {
        yield* settledWithin(live.nextClose(), SETTLE_MS);
      }
      expect(live.open()).toBe(1);
      // Requests still ride the first channel.
      const before = live.sentBy();
      expect(yield* askThrough(a, identity)).toBe(200);
      const after = live.sentBy();
      expect((after[0] ?? 0) - (before[0] ?? 0)).toBeGreaterThan(0);
      expect(after.slice(1).reduce((x, y) => x + y, 0)).toBe(
        before.slice(1).reduce((x, y) => x + y, 0),
      );
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/**
 * What the address of an open channel does to new connections while the channel itself works: the test's own case, or a healthy address as the control.
 */
const OPEN_ADDRESS_CASES = [
  { label: "healthy (control)", spoil: () => undefined, unanswered: false },
  { label: "answering busy", spoil: (tap: Tap) => tap.answerBusy(), unanswered: false },
  { label: "cutting new connections", spoil: (tap: Tap) => tap.cutNew(true), unanswered: false },
  {
    label: "leaving new handshakes unanswered",
    // Far past the span, and within a timer's range, which would otherwise fire at once.
    spoil: (tap: Tap) => tap.slowNew(Duration.toMillis(Duration.days(1))),
    unanswered: true,
  },
] as const;

it.effect.each(OPEN_ADDRESS_CASES)(
  "measures the other routes every interval while the open channel's address is $label",
  ({ spoil, unanswered }) =>
    Effect.scoped(
      Effect.gen(function* () {
        // The test runs each round at the layer's own cadence, so every round is counted.
        const { identity, b, a } = yield* productionMachine(undefined, "test");
        const dialTimeoutMs = Duration.toMillis(
          MeshChannels.MeshChannelTimings.defaultValue().dialTimeout,
        );
        const open = yield* tapTo(b.url);
        const other = yield* tapTo(b.url);
        const entry = yield* entryFor(box, identity, open.url, other.url);
        yield* a.channels.setRoutes(() => [entry]);
        expect(yield* askThrough(a, identity)).toBe(200);
        let dialled: (() => void) | undefined;
        open.onConnection(() => dialled?.());
        const otherAt: Array<number> = [];
        const openAt: Array<number> = [];
        const roundsAt: Array<number> = [];
        // Per round where an unanswered pricing dial and a handshake to the other route both ran: whether the other's came first.
        const otherFirst: Array<boolean> = [];
        const counted = { other: other.connections(), open: open.connections() };
        /**
         * One round, at the layer's cadence. Once `spoiled`, a handshake the open address leaves unanswered waits out its dial deadline while the round runs, as the layer's clock lets it.
         */
        const tick = (spoiled: boolean) =>
          Effect.gen(function* () {
            yield* TestClock.adjust(Duration.millis(STATED.probeTickMs));
            if (spoiled && unanswered) {
              const reached = new Promise<"dialled">((settle) => {
                dialled = () => settle("dialled");
              });
              const round = yield* Effect.forkChild(a.channels.probe);
              const first = yield* Effect.raceFirst(
                Fiber.join(round).pipe(Effect.as("ended" as const)),
                Effect.promise(() => reached),
              );
              const otherBeforeDial = other.connections() > counted.other;
              if (first === "dialled") yield* TestClock.adjust(Duration.millis(dialTimeoutMs));
              yield* Fiber.join(round);
              if (first === "dialled" && other.connections() > counted.other) {
                otherFirst.push(otherBeforeDial);
              }
            } else {
              yield* a.channels.probe;
            }
            dialled = undefined;
            const nowMs = yield* Clock.currentTimeMillis;
            roundsAt.push(nowMs);
            if (other.connections() > counted.other) otherAt.push(nowMs);
            if (open.connections() > counted.open) openAt.push(nowMs);
            counted.other = other.connections();
            counted.open = open.connections();
          });
        // Both routes are priced first, the open one by a full window of handshakes.
        const pricingTicks = (PRICING_ROUNDS * MESH_ROUTE_PROBE_INTERVAL_MS) / STATED.probeTickMs;
        for (let round = 0; round < pricingTicks; round++) yield* tick(false);
        expect(yield* ridesFirstChannel(a, identity, open)).toBe(true);
        spoil(open);
        otherAt.length = 0;
        openAt.length = 0;
        roundsAt.length = 0;
        const startMs = yield* Clock.currentTimeMillis;
        // Long enough for the open route's price to age past the re-pricing interval several times, with a request well inside each in-use window to keep the machine measured.
        const spanMs = 4 * MESH_ROUTE_REPRICE_MS;
        for (let round = 1; (yield* Clock.currentTimeMillis) - startMs < spanMs; round++) {
          yield* tick(true);
          if (round % (MESH_ROUTE_REPRICE_MS / STATED.probeTickMs) === 0) {
            expect(yield* askThrough(a, identity)).toBe(200);
          }
        }
        const endMs = yield* Clock.currentTimeMillis;
        const gaps = (marks: ReadonlyArray<number>) =>
          marks.slice(1).map((time, index) => time - (marks[index] ?? 0));
        // The other route was handshaken in every measuring interval of the span, as in the control, give or take the spacing of the rounds: the open route's pricing never took the budget from it nor held the queue ahead of it.
        const spacingMs = Math.max(...gaps([startMs, ...roundsAt]));
        expect(Math.max(...gaps([startMs, ...otherAt, endMs]))).toBeLessThanOrEqual(
          MESH_ROUTE_PROBE_INTERVAL_MS + spacingMs,
        );
        // A pricing dial left unanswered held no other route's handshake behind its deadline.
        expect(otherFirst.every(Boolean)).toBe(true);
        if (unanswered) expect(otherFirst.length).toBeGreaterThan(0);
        // The open address was dialled for its price, and at most once a measuring interval.
        expect(openAt.length).toBeGreaterThan(1);
        expect(Math.min(...gaps(openAt))).toBeGreaterThanOrEqual(MESH_ROUTE_PROBE_INTERVAL_MS);
        // And requests still ride the channel opened first.
        expect(yield* ridesFirstChannel(a, identity, open)).toBe(true);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("runs no measuring round of its own when the test runs them", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* productionMachine(undefined, "test");
      const open = yield* tapTo(b.url);
      const other = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, open.url, other.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      // The other route is due at once, so any round of the layer's own would handshake it, and a handshake reaches the tap well within the settling time.
      let reached: (() => void) | undefined;
      const dialled = new Promise<void>((settle) => {
        reached = settle;
      });
      other.onConnection(() => reached?.());
      yield* TestClock.adjust(Duration.millis(4 * MESH_ROUTE_PROBE_INTERVAL_MS));
      expect(
        yield* Effect.promise(() =>
          settlesWithin(
            dialled.then(() => true),
            SETTLE_MS,
            false,
          ),
        ),
      ).toBe(false);
      expect(other.connections()).toBe(0);
      yield* a.channels.probe;
      expect(other.connections()).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it("times a handshake on the process's clock unless a test states its cost", () => {
  // Two made-up readings stand for the dial's start and end, so the price must be their difference in milliseconds: not nothing, not a reading itself, not another unit.
  const clock = vi.spyOn(performance, "now").mockReturnValueOnce(5_000).mockReturnValueOnce(5_040);
  try {
    const elapsed = MeshChannels.MeshHandshakeTimer.defaultValue()("http://127.0.0.1:1/");
    expect(elapsed()).toBe(40);
  } finally {
    clock.mockRestore();
  }
});

it.effect("measures on its own once a probe tick has passed, as deployed", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const open = yield* tapTo(b.url);
      const other = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, open.url, other.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      // The other route is due at once, so the layer's first round handshakes it, and that reaches the tap well within the settling time.
      let reached: (() => void) | undefined;
      const dialled = new Promise<boolean>((settle) => {
        reached = () => settle(true);
      });
      other.onConnection(() => reached?.());
      yield* TestClock.adjust(Duration.millis(STATED.probeTickMs));
      expect(yield* Effect.promise(() => settlesWithin(dialled, SETTLE_MS, false))).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
