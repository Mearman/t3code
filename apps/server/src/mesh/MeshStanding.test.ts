import { NodeHttpServer } from "@effect/platform-node";
import { expect, it } from "@effect/vitest";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Context from "effect/Context";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";

import type { MeshChannel } from "@t3tools/shared/mesh/channel";

import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as MeshChannelRoute from "./MeshChannelRoute.ts";
import { MeshInbound } from "./MeshChannelRoute.ts";
import * as MeshChannels from "./MeshChannels.ts";
import * as MeshStanding from "./MeshStanding.ts";
import {
  askInChannel,
  countingTo,
  cuttableTo,
  linkedLabels,
  machine,
  type Machine,
  NO_ROUTE,
  trust,
} from "./MeshRelay.testkit.ts";

// Checks run when a test asks for one, so a channel that closes may be reopened at the next.
const KEEPS = { backoffFirst: Duration.zero };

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

it.live("a machine offers a kept channel only to a machine that says it relays", () =>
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
      while ((yield* Queue.take(c.keeperEvents)) !== "closed") continue;
      yield* c.runCheck;
      expect(toB.connections()).toBe(kept + 1);
      expect(yield* reaches(b, c)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/**
 * Makes an authenticated call from `from` to `to` over its channel, as linked machines do, which
 * moves that channel out of `to`'s anonymous pool.
 */
const authenticatedCall = (from: Machine, to: Machine) =>
  Effect.gen(function* () {
    const resolved = yield* from.links
      .resolve(to.descriptor.environmentId)
      .pipe(Effect.provide(from.context));
    yield* askInChannel(from, to, to, `Bearer ${resolved.token}`);
  });

it.live("machines behind one address keep channels past the anonymous share of that address", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const defaults = MeshChannelRoute.MeshChannelLimits.defaultValue();
      const b = yield* machine("b", {
        relayEnabled: true,
        channelLimits: { anonymous: { ...defaults.anonymous, maxPerSource: 1 } },
      });
      const keepers = [];
      for (const name of ["c1", "c2", "c3"]) {
        const c = yield* machine(name, { keepsRelays: KEEPS });
        const toC = yield* cuttableTo(c.served.url);
        yield* trust(b, c, toC.url);
        yield* trust(c, b);
        yield* authenticatedCall(c, b);
        toC.cut();
        keepers.push(c);
      }
      for (const c of keepers) yield* c.runCheck;
      for (const c of keepers) expect(yield* reaches(b, c)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a machine keeps a channel to its relay whatever links that do not relay come first", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", { keepsRelays: { ...KEEPS, maxRelays: 1 } });
      const b = yield* machine("b", { relayEnabled: true });
      const toC = yield* cuttableTo(c.served.url);
      yield* trust(b, c, toC.url);
      // Labels order the links, so these come before B.
      for (const name of ["a0", "a1", "a2"]) yield* trust(c, yield* machine(name));
      yield* trust(c, b);
      toC.cut();
      yield* c.runCheck;
      expect(yield* reaches(b, c)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay that refuses a kept channel is not asked again for a while", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // B relays but never pinned C, so it refuses C's hello.
      const c = yield* machine("c", { keepsRelays: KEEPS });
      const b = yield* machine("b", { relayEnabled: true });
      const toB = yield* countingTo(b.served.url);
      yield* trust(c, b, toB.url);
      yield* c.runCheck;
      const asked = toB.connections();
      yield* c.runCheck;
      yield* c.runCheck;
      expect(toB.connections()).toBe(asked);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a kept channel stops being a route when its relay turns relaying off", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { b, c } = yield* behindNat({});
      yield* c.runCheck;
      expect(yield* reaches(b, c)).toBe(true);
      yield* b.served.settings.updateSettings({ meshRelayEnabled: false });
      expect(yield* reaches(b, c)).toBe(false);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a keeper waits twice as long after each failure to reopen its channel", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const first = Duration.seconds(5);
      const c = yield* machine("c", { keepsRelays: { backoffFirst: first } });
      const b = yield* machine("b", { relayEnabled: true });
      const toC = yield* cuttableTo(c.served.url);
      const toLiveB = yield* cuttableTo(b.served.url);
      const toB = yield* countingTo(toLiveB.url);
      yield* trust(b, c, toC.url);
      yield* trust(c, b, toB.url);
      toC.cut();
      yield* c.runCheck;
      expect(yield* reaches(b, c)).toBe(true);
      toLiveB.cut();
      while ((yield* Queue.take(c.keeperEvents)) !== "closed") continue;
      const attemptsAt = (after: Duration.Duration) =>
        Effect.gen(function* () {
          yield* c.advanceKeeperClock(after);
          const before = toB.connections();
          yield* c.runCheck;
          return toB.connections() - before;
        });
      // Each attempt fails: retried after the first wait, then twice it, then four times.
      expect(yield* attemptsAt(first)).toBe(1);
      expect(yield* attemptsAt(first)).toBe(1);
      expect(yield* attemptsAt(first)).toBe(0);
      expect(yield* attemptsAt(first)).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a hello proves its sender only in the channel it was signed for", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true });
      yield* trust(b, c);
      const inbound = yield* MeshInbound.pipe(
        Effect.provide(
          MeshStanding.layerInbound.pipe(
            Layer.provide(
              Layer.succeedContext(
                Context.make(PeerLinks.PeerLinks, b.links).pipe(
                  Context.add(
                    MeshChannels.MeshChannelPaths,
                    Context.get(b.context, MeshChannels.MeshChannelPaths),
                  ),
                  Context.add(ServerSettings.ServerSettingsService, b.served.settings),
                ),
              ),
            ),
          ),
        ),
      );
      const signedFor = new Uint8Array(32).fill(1);
      const statement = MeshStanding.meshHelloStatement(
        c.identity.privateKey,
        c.descriptor.environmentId,
      )(signedFor);
      const hello = (handshakeHash: Uint8Array) =>
        inbound.hello({ statement, handshakeHash, channel: idleChannel() });
      expect(yield* hello(new Uint8Array(32).fill(2))).toBe(false);
      expect(yield* hello(signedFor)).toBe(true);
      yield* b.served.settings.updateSettings({ meshRelayEnabled: false });
      expect(yield* hello(signedFor)).toBe(false);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** A channel that carries nothing, for deciding a hello without opening one. */
const idleChannel = (): MeshChannel => ({
  receive: () => "traffic",
  ping: () => {},
  keepaliveTick: () => {},
  open: () => 1,
  send: () => {},
  end: () => {},
  reset: () => {},
  consume: () => {},
  credit: () => 0,
  drain: () => {},
  close: () => {},
  closed: false,
  streams: 0,
});
