// @effect-diagnostics nodeBuiltinImport:off - A proxy that can go dark stands in for a dead route.
import * as NodeNet from "node:net";
import * as NodeTimers from "node:timers";

import { NodeHttpServer } from "@effect/platform-node";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import { expect, it } from "@effect/vitest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import {
  certified,
  closesWithin,
  entryFor,
  linking,
  rawChannel,
  serveMachine,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import { MeshChannelLimits } from "./MeshChannelRoute.ts";
import { MeshKeepaliveTiming } from "./MeshChannels.ts";

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
// Real time: the initiator's keepalive runs on a Node timer, as a socket's own timers do.
const FAST = { intervalMs: 40, maxMisses: 2 };
const SETTLE_MS = 2_000;

/** A proxy to `url` that forwards until `goDark`, then swallows every byte both ways. */
const darkeningProxy = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<{
          readonly url: string;
          readonly goDark: () => void;
          readonly server: NodeNet.Server;
          readonly sockets: Set<NodeNet.Socket>;
        }>((resolve) => {
          const target = new URL(url);
          let dark = false;
          const sockets = new Set<NodeNet.Socket>();
          const server = NodeNet.createServer((client) => {
            const upstream = NodeNet.connect(Number(target.port), target.hostname);
            for (const socket of [client, upstream]) {
              sockets.add(socket);
              socket.on("error", () => {});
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
              goDark: () => {
                dark = true;
              },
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

/** Waits real time, while the test clock is held. */
const realWait = (ms: number) =>
  Effect.promise(
    () =>
      new Promise<void>((settle) => {
        // @effect-diagnostics-next-line globalTimers:off - the keepalive runs on real time.
        NodeTimers.setTimeout(settle, ms).unref();
      }),
  );

const setUp = Effect.gen(function* () {
  const identity = generateMeshIdentityKeyPair();
  const b = yield* serveMachine({
    descriptor: withIdentity(box, identity),
    proof: identity,
    channel: certified(identity, box.environmentId),
  });
  const proxy = yield* darkeningProxy(b.url);
  const a = yield* linking(laptop).pipe(Effect.provideService(MeshKeepaliveTiming, FAST));
  const entry = yield* entryFor(box, identity, proxy.url);
  yield* a.channels.setRoutes(() => [entry]);
  const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
  const get = Effect.promise(() =>
    meshFetch(`${meshOriginFor(entry.fingerprint)}/.well-known/t3/environment`).then(
      (response) => response.status,
      () => 0,
    ),
  );
  const failures = yield* a.channels.routeFailures.pipe(
    Stream.take(1),
    Stream.runCollect,
    Effect.forkScoped,
  );
  return { a, b, proxy, entry, get, failures };
});

it.live("a route that goes dark is reported as failed after the miss limit, and nothing else", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { proxy, entry, get, failures } = yield* setUp;
      expect(yield* get).toBe(200);
      proxy.goDark();
      // Not before the limit: fewer misses than it are only a slow answer.
      yield* realWait(FAST.intervalMs * (FAST.maxMisses - 1));
      expect(failures.pollUnsafe()).toBeUndefined();
      // Reported once the limit has passed, within a few more intervals of real time.
      const reported = yield* Fiber.join(failures).pipe(
        Effect.map((failure) => [...failure]),
        Effect.raceFirst(realWait(FAST.intervalMs * (FAST.maxMisses + 10)).pipe(Effect.as("none"))),
      );
      expect(reported).toEqual([
        { fingerprint: entry.fingerprint.replace(/-/gu, ""), url: proxy.url },
      ]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a route that answers its keepalives is never reported, however long it is idle", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { get, failures } = yield* setUp;
      expect(yield* get).toBe(200);
      yield* realWait(FAST.intervalMs * (FAST.maxMisses + 1) * 4);
      expect(failures.pollUnsafe()).toBeUndefined();
      // The channel it opened is still the one in use.
      expect(yield* get).toBe(200);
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
      // Pinging inside every quarter of the idle limit, for twice the limit.
      for (let index = 0; index < 8 && !raw.socket.destroyed; index += 1) {
        channel.ping(Uint8Array.of(0, 0, 0, 0, 0, 0, 0, index + 1));
        yield* realWait(20);
        yield* TestClock.adjust(step);
      }
      expect(yield* closesWithin(raw, SETTLE_MS)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
