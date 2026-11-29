import { NodeHttpServer } from "@effect/platform-node";
import { expect, it } from "@effect/vitest";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Context from "effect/Context";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";

import type { MeshChannel } from "@t3tools/shared/mesh/channel";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";

import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as MeshChannelRoute from "./MeshChannelRoute.ts";
import { MeshInbound } from "./MeshChannelRoute.ts";
import * as MeshChannels from "./MeshChannels.ts";
import * as MeshStanding from "./MeshStanding.ts";
import {
  ask,
  countingTo,
  cuttableTo,
  entryAt,
  linkedLabels,
  machine,
  type Machine,
  NO_ROUTE,
  trust,
} from "./MeshRelay.testkit.ts";

// Checks run when a test asks for one, so a channel that closes may be reopened at the next.
const KEEPS = { backoffFirst: Duration.zero };

/** Channel limits where no channel closes for being idle within any test's run. */
const neverIdle = (() => {
  const defaults = MeshChannelRoute.MeshChannelLimits.defaultValue();
  return {
    anonymous: { ...defaults.anonymous, idleLimit: Duration.days(1) },
    authenticated: { ...defaults.authenticated, idleLimit: Duration.days(1) },
  };
})();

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
      ...(options.bIdleLimit === undefined ? {} : { channelLimits: idleIn(options.bIdleLimit) }),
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

it.live("a kept channel leaves the anonymous share of its address once its hello is proved", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // Two anonymous channels at a time from this address: C's linking channel and one more.
      const defaults = MeshChannelRoute.MeshChannelLimits.defaultValue();
      const b = yield* machine("b", {
        relayEnabled: true,
        channelLimits: { anonymous: { ...defaults.anonymous, maxPerSource: 2 } },
      });
      const c = yield* machine("c", { keepsRelays: KEEPS });
      const toC = yield* cuttableTo(c.served.url);
      yield* trust(b, c, toC.url);
      yield* trust(c, b);
      toC.cut();
      yield* c.runCheck;
      expect(yield* reaches(b, c)).toBe(true);
      // Another machine at the same address still gets an anonymous channel.
      const d = yield* machine("d");
      d.heard.push(yield* entryAt(b, b.served.url));
      const opened = yield* Context.get(d.context, MeshChannels.MeshChannels)
        .open(b.fingerprint, "b")
        .pipe(Effect.exit);
      expect(opened._tag).toBe("Success");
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
      // It lasts, so its closing is no failure; the attempts after it are.
      yield* c.advanceKeeperClock(Duration.minutes(2));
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
      // Only a hello that proves its sender is ever offered the trusted pool.
      let promoted = 0;
      let undone = 0;
      const hello = (handshakeHash: Uint8Array, statementSent = statement) =>
        inbound.hello({
          statement: statementSent,
          handshakeHash,
          channel: idleChannel(),
          promote: () => {
            promoted += 1;
            return true;
          },
          onClosed: () => {
            undone += 1;
          },
        });
      expect(yield* hello(new Uint8Array(32).fill(2))).toBe(false);
      const stranger = MeshStanding.meshHelloStatement(
        generateMeshIdentityKeyPair().privateKey,
        c.descriptor.environmentId,
      )(signedFor);
      expect(yield* hello(signedFor, stranger)).toBe(false);
      expect(promoted).toBe(0);
      expect(yield* hello(signedFor)).toBe(true);
      expect(promoted).toBe(1);
      // A taken channel is a route only until it closes.
      expect(undone).toBe(1);
      yield* b.served.settings.updateSettings({ meshRelayEnabled: false });
      expect(yield* hello(signedFor)).toBe(false);
      expect(promoted).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a channel's hello is decided once, whatever else it opens on a control stream", () =>
  Effect.scoped(
    Effect.gen(function* () {
      let decided = 0;
      const b = yield* machine("b", {
        relayEnabled: true,
        inbound: {
          hello: () =>
            Effect.sync(() => {
              decided += 1;
              return false;
            }),
        },
      });
      const a = yield* machine("a");
      yield* trust(a, b);
      const channel = yield* Context.get(a.context, MeshChannels.MeshChannelPaths)
        .channel(b.fingerprint, { relay: false })
        .pipe(Effect.orDie);
      const silent = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };
      for (let hello = 0; hello < 3; hello += 1) {
        channel.end(channel.open("control", new TextEncoder().encode("hello"), silent));
      }
      // A request after them on the same channel is answered only once B has read all three.
      expect(yield* reaches(a, b)).toBe(true);
      expect(decided).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("what a taken hello made of a channel is undone once that channel closes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const undone = yield* Deferred.make<void>();
      // B takes every hello, and hears when the channel it took has closed.
      const b = yield* machine("b", {
        relayEnabled: true,
        inbound: {
          hello: (input) =>
            Effect.sync(() => {
              input.promote();
              input.onClosed(() => Deferred.doneUnsafe(undone, Effect.void));
              return true;
            }),
        },
      });
      const c = yield* machine("c", { keepsRelays: KEEPS });
      const toB = yield* countingTo(b.served.url);
      yield* trust(c, b, toB.url);
      yield* c.runCheck;
      expect(yield* Queue.take(c.keeperEvents)).toBe("kept");
      yield* b.served.settings.updateSettings({ linkedEnvironmentsEnabled: false });
      yield* Deferred.await(undone);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a kept channel is a route only while it is open and the latest one kept", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine("b", { relayEnabled: true });
      const paths = Context.get(b.context, MeshChannels.MeshChannelPaths);
      // An identity B has no route to, so only a kept channel reaches it.
      const fingerprint = (yield* machine("c")).fingerprint;
      const reached = paths.channel(fingerprint, { relay: false }).pipe(Effect.option);
      const first = idleChannel();
      yield* paths.adoptInbound(fingerprint, first);
      expect(yield* reached).toEqual(Option.some(first));
      const second = idleChannel();
      const dropSecond = yield* paths.adoptInbound(fingerprint, second);
      // The one kept before is closed, not left open beside its replacement.
      expect(first.closed).toBe(true);
      expect(yield* reached).toEqual(Option.some(second));
      // Closed but not yet dropped, it is no route; once dropped it is gone.
      second.close();
      expect(yield* reached).toEqual(Option.none());
      const third = idleChannel();
      const dropThird = yield* paths.adoptInbound(fingerprint, third);
      dropSecond();
      expect(yield* reached).toEqual(Option.some(third));
      dropThird();
      expect(yield* reached).toEqual(Option.none());
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** A channel that carries nothing, for deciding a hello without opening one; `close` closes it. */
const idleChannel = (): MeshChannel => {
  let closed = false;
  return {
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
    close: () => {
      closed = true;
    },
    get closed() {
      return closed;
    },
    streams: 0,
  };
};

it.live("a machine keeps no channel its relay could not move out of the anonymous pool", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // B's trusted pool takes nobody, so a proved hello still cannot leave the anonymous one.
      const defaults = MeshChannelRoute.MeshChannelLimits.defaultValue();
      const c = yield* machine("c", { keepsRelays: KEEPS });
      const b = yield* machine("b", {
        relayEnabled: true,
        channelLimits: { authenticated: { ...defaults.authenticated, maxPerSource: 0 } },
      });
      const toC = yield* cuttableTo(c.served.url);
      yield* trust(b, c, toC.url);
      yield* trust(c, b);
      toC.cut();
      yield* c.runCheck;
      expect(yield* reaches(b, c)).toBe(false);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay that went away does not keep a reachable relay from being kept", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", { keepsRelays: { ...KEEPS, maxRelays: 1 } });
      const a0 = yield* machine("a0", { relayEnabled: true });
      const b = yield* machine("b", { relayEnabled: true });
      const toC = yield* cuttableTo(c.served.url);
      const toA0 = yield* cuttableTo(a0.served.url);
      yield* trust(b, c, toC.url);
      yield* trust(a0, c, toC.url);
      yield* trust(c, a0, toA0.url);
      yield* trust(c, b);
      yield* c.runCheck;
      // A0, first by label, held the one place; it goes away for good, and C stays behind NAT.
      toA0.cut();
      toC.cut();
      while ((yield* Queue.take(c.keeperEvents)) !== "closed") continue;
      yield* c.runCheck;
      yield* c.advanceKeeperClock(Duration.hours(1));
      yield* c.runCheck;
      expect(yield* reaches(b, c)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay that refuses gives its place to the next one that relays", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", { keepsRelays: { ...KEEPS, maxRelays: 1 } });
      // A0 relays but never pinned C, so it refuses C's hello. It never closes an idle channel
      // itself, so only C's keeper can close the one A0 refused.
      const a0 = yield* machine("a0", { relayEnabled: true, channelLimits: neverIdle });
      const b = yield* machine("b", { relayEnabled: true });
      const toC = yield* cuttableTo(c.served.url);
      const toA0 = yield* countingTo(a0.served.url);
      yield* trust(b, c, toC.url);
      yield* trust(c, a0, toA0.url);
      yield* trust(c, b);
      toC.cut();
      yield* c.runCheck;
      expect(yield* reaches(b, c)).toBe(true);
      // The refusal stands: A0 is neither asked again nor given B's place.
      const asked = toA0.connections();
      // And the channel A0 refused is closed, not left open on A0's anonymous pool.
      while ((yield* Queue.take(toA0.closed)) !== asked) continue;
      yield* c.runCheck;
      expect(toA0.connections()).toBe(asked);
      expect(yield* reaches(b, c)).toBe(true);
      // A refused channel was never kept, so its close is no kept channel closing: B's channel
      // is the one kept, and nothing closed.
      expect(yield* Queue.takeAll(c.keeperEvents)).toEqual(["kept"]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay that never answers a hello gives its place to the next within the deadline", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", {
        keepsRelays: { ...KEEPS, maxRelays: 1, answerDeadline: Duration.millis(300) },
      });
      // A0 takes C's channel and never decides its hello, nor closes it for being idle, so only
      // C's deadline moves on from it.
      const a0 = yield* machine("a0", {
        relayEnabled: true,
        inbound: { hello: () => Effect.never },
        channelLimits: neverIdle,
      });
      const b = yield* machine("b", { relayEnabled: true });
      const toC = yield* cuttableTo(c.served.url);
      yield* trust(b, c, toC.url);
      yield* trust(c, a0);
      yield* trust(c, b);
      toC.cut();
      // One check: A0's silence costs the deadline, not every check after it.
      yield* c.runCheck;
      expect(yield* reaches(b, c)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a machine keeps channels to no more relays than its cap", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", { keepsRelays: { ...KEEPS, maxRelays: 2 } });
      for (const name of ["r1", "r2", "r3", "r4"]) {
        const r = yield* machine(name, { relayEnabled: true });
        yield* trust(r, c);
        yield* trust(c, r);
      }
      yield* c.runCheck;
      yield* c.runCheck;
      let open = 0;
      let most = 0;
      for (const event of yield* Queue.takeAll(c.keeperEvents)) {
        open += event === "kept" ? 1 : -1;
        most = Math.max(most, open);
      }
      expect(most).toBe(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay's earlier relayed channel to a machine does not hide the one it keeps", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", { keepsRelays: KEEPS });
      const d = yield* machine("d", { relayEnabled: true });
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      const toC = yield* cuttableTo(c.served.url);
      yield* trust(d, c);
      yield* trust(b, d);
      yield* trust(b, c, toC.url);
      yield* trust(c, b);
      yield* trust(a, b);
      toC.cut();
      // B reaches C through D first, so it holds a relayed channel to C; then C keeps one to B.
      expect(yield* reaches(b, c)).toBe(true);
      yield* c.runCheck;
      const onward = yield* ask(a, b, c);
      onward.socket.destroy();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live(
  "a relay that takes a kept channel and closes it at once is asked again ever more slowly",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const first = Duration.seconds(5);
        const defaults = MeshChannelRoute.MeshChannelLimits.defaultValue();
        const c = yield* machine("c", { keepsRelays: { backoffFirst: first } });
        // B closes a trusted channel as soon as it goes quiet.
        const b = yield* machine("b", {
          relayEnabled: true,
          channelLimits: {
            authenticated: { ...defaults.authenticated, idleLimit: Duration.millis(50) },
          },
        });
        const toC = yield* cuttableTo(c.served.url);
        const toB = yield* countingTo(b.served.url);
        yield* trust(b, c, toC.url);
        yield* trust(c, b, toB.url);
        toC.cut();
        const attemptAfter = (after: Duration.Duration) =>
          Effect.gen(function* () {
            yield* c.advanceKeeperClock(after);
            const before = toB.connections();
            yield* c.runCheck;
            const made = toB.connections() - before;
            if (made > 0) while ((yield* Queue.take(c.keeperEvents)) !== "closed") continue;
            return made;
          });
        expect(yield* attemptAfter(Duration.zero)).toBeGreaterThan(0);
        // Each is taken and closed at once, so each counts as a failure: 5 s, then 10 s.
        expect(yield* attemptAfter(first)).toBeGreaterThan(0);
        expect(yield* attemptAfter(first)).toBe(0);
        expect(yield* attemptAfter(first)).toBeGreaterThan(0);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a machine offers no kept channel to a link whose descriptor says it does not relay", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", { keepsRelays: KEEPS });
      const a0 = yield* machine("a0");
      const toA0 = yield* countingTo(a0.served.url);
      yield* trust(c, a0, toA0.url);
      // Its descriptor is read over the channel linking left open, so a kept one is a new one.
      const before = toA0.connections();
      yield* c.runCheck;
      expect(toA0.connections()).toBe(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
