import { NodeHttpServer } from "@effect/platform-node";
import {
  generateMeshIdentityKeyPair,
  meshIdentityFingerprint,
  type MeshIdentityKeyPair,
} from "@t3tools/shared/mesh/identity";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import {
  MESH_ROUTE_DOWN_AFTER_FAILURES,
  MESH_ROUTE_MAX_CANDIDATES,
  MESH_ROUTE_PROBE_BURST,
  MESH_ROUTE_PROBE_INTERVAL_MS,
} from "@t3tools/shared/mesh/routes";
import { expect, it } from "@effect/vitest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Ref from "effect/Ref";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as TestClock from "effect/testing/TestClock";

import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import {
  certified,
  concatenated,
  entryFor,
  type Linking,
  linking,
  serveMachine,
  tapTo,
  trust,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import * as MeshChannelRoute from "./MeshChannelRoute.ts";

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");

const ANONYMOUS = MeshChannelRoute.MeshChannelLimits.defaultValue().anonymous;

/** A machine with the channel, and the machine that reaches it. */
const routedMachine = (limits?: Partial<typeof MeshChannelRoute.MeshChannelLimits.Service>) =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const b = yield* serveMachine({
      descriptor: withIdentity(box, identity),
      proof: identity,
      channel: certified(identity, box.environmentId),
      ...(limits === undefined ? {} : { limits }),
    });
    return { identity, b, a: yield* linking(laptop) };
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

const bytesSent = (tap: { readonly sent: ReadonlyArray<Buffer> }) =>
  tap.sent.reduce((total, chunk) => total + chunk.length, 0);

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

      // The channel ends, as when its machine restarts; the request riding it may fail with it.
      for (const socket of live.sockets) socket.destroy();
      yield* Effect.exit(askThrough(a, identity));
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(dead.connections()).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("reopens at the best route once the machine ends a channel at its lifetime", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // The idle limit is longer than the lifetime, so the lifetime is what ends the channel.
      const lifetime = ANONYMOUS.lifetime;
      const { identity, b, a } = yield* routedMachine({
        anonymous: { ...ANONYMOUS, idleLimit: Duration.times(lifetime, 2) },
      });
      const dead = yield* tapTo(b.url);
      dead.goDark();
      const live = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, dead.url, live.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      const opened = live.connections();

      // However busy, the machine closes the channel at its lifetime; measuring goes on, and the next request opens a new channel at the route that works, not the one announced first.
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

it.effect("moves new requests off a route that stops carrying anything", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
      const first = yield* tapTo(b.url);
      const second = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, first.url, second.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(bytesSent(first)).toBeGreaterThan(0);

      // Its network went away: the open connection stays up but nothing crosses it, and a request already riding it would wait for ever.
      first.goDark();
      const swallowed = first.swallowed();
      const stuck = yield* Effect.forkChild(askThrough(a, identity));
      yield* Effect.promise(() => swallowed);
      for (let round = 0; round < MESH_ROUTE_DOWN_AFTER_FAILURES; round++) {
        yield* TestClock.adjust(Duration.millis(MESH_ROUTE_PROBE_INTERVAL_MS));
        yield* a.channels.probe;
      }
      // Found down, its channel closes: the stuck request fails, and new ones take the other route.
      expect(Exit.isFailure(yield* Fiber.await(stuck))).toBe(true);
      const before = bytesSent(second);
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(bytesSent(second)).toBeGreaterThan(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a machine too busy for a probe keeps its route and the channel open over it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // The open channel holds the one slot the machine gives this source, so probes are refused.
      const { identity, b, a } = yield* routedMachine({
        anonymous: { ...ANONYMOUS, maxPerSource: 1, idleLimit: Duration.minutes(10) },
      });
      const tap = yield* tapTo(b.url);
      const entry = yield* entryFor(box, identity, tap.url);
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);
      for (let round = 0; round < MESH_ROUTE_DOWN_AFTER_FAILURES; round++) {
        yield* TestClock.adjust(Duration.millis(MESH_ROUTE_PROBE_INTERVAL_MS));
        yield* a.channels.probe;
      }
      // The refused probes did not count the route down, so the request rides the same channel.
      const connections = tap.connections();
      expect(yield* askThrough(a, identity)).toBe(200);
      expect(tap.connections()).toBe(connections);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("moves to a route a network change brought, without waiting out the old one", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { identity, b, a } = yield* routedMachine();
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
      const { identity, b, a } = yield* routedMachine();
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
      const dark = yield* Effect.forEach(
        Array.from({ length: MESH_ROUTE_MAX_CANDIDATES * 2 }),
        () => tapTo(b.url),
      );
      for (const tap of dark) tap.goDark();
      const entry = yield* entryFor(box, identity, live.url, ...dark.map((tap) => tap.url));
      yield* a.channels.setRoutes(() => [entry]);
      expect(yield* askThrough(a, identity)).toBe(200);

      for (let change = 0; change < MESH_ROUTE_MAX_CANDIDATES * 4; change++) {
        yield* a.channels.networkChanged;
      }
      const dialled = dark.reduce((total, tap) => total + tap.connections(), 0);
      expect(dialled).toBeGreaterThan(0);
      expect(dialled).toBeLessThanOrEqual(MESH_ROUTE_PROBE_BURST);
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
      for (const socket of tap.sockets) socket.destroy();
      yield* Effect.exit(askThrough(a, identity));
      expect(yield* askThrough(a, identity)).toBe(200);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
