// @effect-diagnostics nodeBuiltinImport:off - A machine behind NAT is modelled by cutting a socket.
import * as NodeNet from "node:net";

import { NodeHttpServer } from "@effect/platform-node";
import { expect, it } from "@effect/vitest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";

import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";

import * as MeshChannelRoute from "./MeshChannelRoute.ts";
import {
  countingTo,
  linkedLabels,
  machine,
  type Machine,
  NO_ROUTE,
  trust,
} from "./MeshRelay.testkit.ts";

// Checks run when a test asks for one, so a channel that closes may be reopened at the next.
const KEEPS = { backoffFirst: Duration.zero };

/**
 * An address that forwards to `url` until it is cut: then it refuses new connections and drops the ones it carries, as a machine that moved behind NAT. It also counts connections.
 */
const cuttableTo = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<{
          readonly url: string;
          readonly cut: () => void;
          readonly server: NodeNet.Server;
        }>((resolve) => {
          const target = new URL(url);
          const sockets = new Set<NodeNet.Socket>();
          const server = NodeNet.createServer((client) => {
            const upstream = NodeNet.connect(Number(target.port), target.hostname);
            client.pipe(upstream);
            upstream.pipe(client);
            for (const socket of [client, upstream]) {
              sockets.add(socket);
              socket.on("error", () => {});
              socket.on("close", () => sockets.delete(socket));
            }
          });
          server.listen(0, "127.0.0.1", () => {
            const address = server.address();
            const port = typeof address === "object" && address !== null ? address.port : 0;
            resolve({
              url: `http://127.0.0.1:${port}`,
              cut: () => {
                server.close();
                for (const socket of sockets) socket.destroy();
              },
              server,
            });
          });
        }),
    ),
    (cuttable) => Effect.sync(() => cuttable.cut()),
  );

/** Channel limits where either pool closes a channel idle for `idleLimit`. */
const idleIn = (idleLimit: Duration.Duration) => {
  const defaults = MeshChannelRoute.MeshChannelLimits.defaultValue();
  return {
    anonymous: { ...defaults.anonymous, idleLimit },
    authenticated: { ...defaults.authenticated, idleLimit },
  };
};

/** Whether `from` reaches `to` over its links now. */
const reaches = (from: Machine, to: Machine) =>
  from.links.resolve(to.descriptor.environmentId).pipe(
    Effect.provide(from.context),
    Effect.as(true),
    Effect.orElseSucceed(() => false),
  );

/**
 * C trusted B and B trusted C while they could reach each other; then C went behind NAT, so B
 * can no longer dial it, while C can still dial B. `toB` counts the connections C makes to B.
 */
const behindNat = (options: {
  readonly relayEnabled?: boolean;
  readonly cPrivateNetworkOnly?: boolean;
  readonly cKeeps?: boolean;
  readonly bIdleLimit?: Duration.Duration;
}) =>
  Effect.gen(function* () {
    const c = yield* machine("c", {
      ...(options.cKeeps === false ? {} : { keepsRelays: KEEPS }),
      ...(options.cPrivateNetworkOnly === true ? { privateNetworkOnly: true } : {}),
    });
    const b = yield* machine("b", {
      relayEnabled: options.relayEnabled ?? true,
      ...(options.bIdleLimit === undefined
        ? {}
        : { channelLimits: idleIn(options.bIdleLimit) }),
    });
    const toC = yield* cuttableTo(c.served.url);
    const toB = yield* countingTo(b.served.url);
    yield* trust(b, c, toC.url);
    if (options.cKeeps !== false) yield* trust(c, b, toB.url);
    toC.cut();
    return { b, c, toB };
  });

it.live("a relay reaches a machine it cannot dial over the channel that machine keeps to it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { b, c } = yield* behindNat({});
      expect(yield* reaches(b, c)).toBe(false);
      yield* c.runCheck;
      expect(yield* reaches(b, c)).toBe(true);
      // A, which has no route to C either, reaches it through B down C's own channel.
      const a = yield* machine("a");
      yield* trust(a, b);
      yield* trust(a, c, NO_ROUTE);
      expect(yield* linkedLabels(c)).toBe(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a machine takes a kept channel only from an identity it pinned that proves it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // C keeps nothing; X claims C's environment with an identity of its own and keeps one.
      const { b, c } = yield* behindNat({ cKeeps: false });
      const x = yield* machine("x", {
        keepsRelays: KEEPS,
        environmentId: c.descriptor.environmentId,
      });
      yield* trust(x, b);
      yield* x.runCheck;
      expect(yield* reaches(b, c)).toBe(false);
      expect(yield* Ref.get(x.served.probes)).toBe(0);
      expect(yield* Ref.get(x.served.bearers)).toEqual([]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a machine takes no kept channel until its owner turns relaying on", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { b, c, toB } = yield* behindNat({ relayEnabled: false });
      yield* c.runCheck;
      const asked = toB.connections();
      expect(yield* reaches(b, c)).toBe(false);
      // Refused, the keeper waits a long while before asking that relay again.
      yield* c.runCheck;
      yield* c.runCheck;
      expect(toB.connections()).toBe(asked);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a private-network machine keeps no channel to a relay unless its owner allows it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { b, c, toB } = yield* behindNat({ cPrivateNetworkOnly: true });
      const before = toB.connections();
      yield* c.runCheck;
      expect(toB.connections()).toBe(before);
      expect(yield* reaches(b, c)).toBe(false);
      yield* c.served.settings.updateSettings({ meshRelayEnabled: true });
      yield* c.runCheck;
      expect(yield* reaches(b, c)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a kept channel closes when idle like any other, and its owner opens another", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { b, c, toB } = yield* behindNat({ bIdleLimit: Duration.millis(300) });
      yield* c.runCheck;
      const kept = toB.connections();
      expect(yield* reaches(b, c)).toBe(true);
      // Nothing keeps it open: B closes it once idle, whatever the keeper does.
      while ((yield* Queue.take(toB.closed)) !== kept) continue;
      yield* c.runCheck;
      expect(toB.connections()).toBe(kept + 1);
      expect(yield* reaches(b, c)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
