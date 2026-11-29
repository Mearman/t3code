// @effect-diagnostics nodeBuiltinImport:off - Streams a relay opens go to this server's listener.
import type * as NodeHttp from "node:http";

import type { EnvironmentId } from "@t3tools/contracts";
import type { MeshChannel } from "@t3tools/shared/mesh/channel";
import { signMeshInitiatorHello, verifyMeshInitiatorHello } from "@t3tools/shared/mesh/identity";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as ServerSettings from "../serverSettings.ts";
import { MeshInbound, markMeshStream } from "./MeshChannelRoute.ts";
import * as MeshChannels from "./MeshChannels.ts";
import * as MeshIdentity from "./MeshIdentity.ts";
import { pinnedLinks } from "./MeshRelay.ts";
import { type MeshStreamAddresses, MeshStreamSocket } from "./MeshStreamSocket.ts";

/** The Node listener this server's HTTP routes run on, for streams that arrive inside channels. */
export class MeshListener extends Context.Service<
  MeshListener,
  { readonly server: NodeHttp.Server }
>()("t3/mesh/MeshStanding/MeshListener") {}

/** How a machine keeps channels open to the relays it trusts, so they can carry channels to it. */
export const MeshStandingLimits = Context.Reference("t3/mesh/MeshStanding/Limits", {
  defaultValue: () => ({
    /** Relays kept at once; the rest are tried as these close. */
    maxRelays: 4,
    /** How often links are looked at for a relay with no channel kept to it. */
    checkEvery: Duration.seconds(30),
    /** After a channel closes or fails: the first wait, doubled per failure up to the last. */
    backoffFirst: Duration.seconds(5),
    backoffLast: Duration.minutes(10),
    /** A relay that refuses the channel, or does not answer in time, is asked again after this. */
    refusedWait: Duration.minutes(30),
    answerDeadline: Duration.seconds(10),
  }),
});

const utf8 = new TextEncoder();

/**
 * When the links are looked at and what the keeper's clock reads. By default: at once, then after
 * `delay` (the next check or the next channel due to reopen), or as soon as a kept channel closes.
 * Tests drive all of it by hand and hear `changed` each time a kept channel opens or closes.
 */
interface StandingSchedule {
  /** The keeper's clock in milliseconds; the Effect clock when absent. */
  readonly now?: () => number;
  readonly wait: (
    round: number,
    delay: Duration.Duration,
    woken: Effect.Effect<void>,
  ) => Effect.Effect<void>;
  readonly changed: (event: "kept" | "closed") => void;
}

export const MeshStandingSchedule = Context.Reference("t3/mesh/MeshStanding/Schedule", {
  defaultValue: (): StandingSchedule => ({
    wait: (round, delay, woken) =>
      round === 0
        ? Effect.void
        : woken.pipe(Effect.timeoutOrElse({ duration: delay, orElse: () => Effect.void })),
    changed: () => {},
  }),
});

/** The hello naming this machine in a channel whose handshake hash it is given. */
export const meshHelloStatement =
  (identityPrivateKey: Uint8Array, environmentId: EnvironmentId) => (handshakeHash: Uint8Array) =>
    utf8.encode(
      JSON.stringify(
        signMeshInitiatorHello({
          identityPrivateKey,
          environmentId,
          handshakeHash,
        }),
      ),
    );

const utf8Decoder = new TextDecoder();
const decodeJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

interface Kept {
  channel: MeshChannel | undefined;
  failures: number;
  retryAtMillis: number;
  /** Whether the machine said it relays, and until when that answer stands. */
  relays: boolean | undefined;
  relaysKnownUntilMillis: number;
}

/**
 * Keeps one outbound channel to each machine this one pinned that says it relays, so it can open
 * streams down the channel when it has no route here. Each channel names this machine with a
 * hello bound to its handshake; streams the relay opens are served as this server's own, from the
 * ends of the connection the channel runs on. The relay's idle close and lifetime apply, and this
 * machine opens a fresh channel after.
 */
const keepChannels = Effect.gen(function* () {
  const links = yield* PeerLinks.PeerLinks;
  const paths = yield* MeshChannels.MeshChannelPaths;
  const identity = yield* MeshIdentity.MeshIdentity;
  const environmentId = yield* (yield* ServerEnvironment.ServerEnvironment).getEnvironmentId;
  const settings = yield* ServerSettings.ServerSettingsService;
  const config = yield* ServerConfig.ServerConfig;
  const { server } = yield* MeshListener;
  const limits = yield* MeshStandingLimits;
  const schedule = yield* MeshStandingSchedule;
  const clock = yield* Clock.Clock;
  const now = schedule.now ?? (() => clock.currentTimeMillisUnsafe());
  const kept = new Map<string, Kept>();
  const woken = yield* Queue.unbounded<void>();

  const backoff = (failures: number) =>
    Math.min(
      Duration.toMillis(limits.backoffLast),
      Duration.toMillis(limits.backoffFirst) * 2 ** Math.max(0, failures - 1),
    );

  const accept = (streamId: number, channel: MeshChannel, addresses: MeshStreamAddresses) => {
    const stream = new MeshStreamSocket(channel, addresses);
    stream.attach(streamId);
    markMeshStream(stream, { server, relayed: false });
    server.emit("connection", stream);
    return stream.handlers;
  };

  const statement = meshHelloStatement(identity.privateKey, environmentId);

  const keep = Effect.fn("MeshStanding.keep")(function* (fingerprint: string, state: Kept) {
    const answer = Deferred.makeUnsafe<boolean>();
    const opened = yield* paths
      .openStanding(fingerprint, {
        accept,
        // A reset after the answer, as when the channel closes, is no second answer.
        hello: {
          statement,
          answered: (taken) => Deferred.doneUnsafe(answer, Effect.succeed(taken)),
        },
        onClosed: (channel) => {
          if (state.channel !== channel) return;
          state.channel = undefined;
          state.retryAtMillis = Math.max(state.retryAtMillis, now() + backoff(state.failures));
          schedule.changed("closed");
          Queue.offerUnsafe(woken, undefined);
        },
      })
      .pipe(Effect.option);
    if (Option.isNone(opened)) {
      state.retryAtMillis = now() + backoff(state.failures);
      return;
    }
    state.channel = opened.value;
    const taken = yield* Deferred.await(answer).pipe(Effect.timeoutOption(limits.answerDeadline));
    if (Option.isSome(taken) && taken.value) {
      state.failures = 0;
      schedule.changed("kept");
      return;
    }
    // Refused or unanswered: not asked again, nor counted as a relay, until its answer is stale.
    state.retryAtMillis = now() + Duration.toMillis(limits.refusedWait);
    state.relays = false;
    state.relaysKnownUntilMillis = state.retryAtMillis;
    opened.value.close();
  });

  const check = Effect.gen(function* () {
    const current = yield* settings.getSettings;
    // A relayed caller may be on no private network, so such a listener keeps none unless asked.
    const allowed =
      current.linkedEnvironmentsEnabled &&
      (config.privateNetworkOnly !== true || current.meshRelayEnabled);
    const pinned = allowed ? yield* pinnedLinks(links) : [];
    const wanted = new Set<string>();
    for (const { fingerprint, environmentId: linked } of pinned) {
      // Only machines that relay count towards the cap, so links that do not never crowd one out.
      if (wanted.size >= limits.maxRelays) break;
      const state = kept.get(fingerprint) ?? {
        channel: undefined,
        failures: 0,
        retryAtMillis: 0,
        relays: undefined,
        relaysKnownUntilMillis: 0,
      };
      kept.set(fingerprint, state);
      if (state.relays === undefined || now() >= state.relaysKnownUntilMillis) {
        const resolved = yield* links.resolve(linked).pipe(Effect.option);
        // Unreached, it says nothing; it is asked again at the next check.
        if (Option.isSome(resolved)) {
          state.relays = resolved.value.capabilities.meshRelay === true;
          state.relaysKnownUntilMillis = now() + Duration.toMillis(limits.refusedWait);
        }
      }
      if (state.relays !== true) continue;
      wanted.add(fingerprint);
      if (state.channel !== undefined || now() < state.retryAtMillis) continue;
      // Counted before it opens: a channel that closes at once backs off like one that failed.
      state.failures += 1;
      yield* keep(fingerprint, state);
    }
    // What a link answered is kept while it is pinned, so a refusal is remembered.
    const stillPinned = new Set(pinned.map((link) => link.fingerprint));
    for (const [fingerprint, state] of kept) {
      if (wanted.has(fingerprint)) continue;
      if (!stillPinned.has(fingerprint)) kept.delete(fingerprint);
      state.channel?.close();
    }
  }).pipe(Effect.ignore);

  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      for (const state of kept.values()) state.channel?.close();
    }),
  );
  // The next check: the usual interval, or sooner when a channel is due to be reopened before it.
  const nextDelay = () => {
    const due = [...kept.values()]
      .filter((state) => state.relays === true && state.channel === undefined)
      .map((state) => state.retryAtMillis - now());
    return Duration.millis(
      Math.max(0, Math.min(Duration.toMillis(limits.checkEvery), ...due)),
    );
  };
  yield* Effect.gen(function* () {
    for (let round = 0; ; round += 1) {
      yield* schedule.wait(round, nextDelay(), Queue.take(woken));
      yield* check;
    }
  }).pipe(Effect.forkScoped);
});

/**
 * Takes a channel a pinned machine keeps here as a route to it, once its hello proves the pinned
 * identity, while this machine relays. Only then can a relay reach a machine it cannot dial.
 */
const adoptChannels = Effect.gen(function* () {
  const links = yield* PeerLinks.PeerLinks;
  const paths = yield* MeshChannels.MeshChannelPaths;
  const settings = yield* ServerSettings.ServerSettingsService;
  // Stopping relaying ends the routes it took, not only the ones it would take.
  yield* settings.streamChanges.pipe(
    Stream.runForEach((changed) =>
      changed.linkedEnvironmentsEnabled && changed.meshRelayEnabled
        ? Effect.void
        : paths.closeInbound,
    ),
    Effect.forkScoped,
  );
  return MeshInbound.of({
    hello: Effect.fn("MeshStanding.hello")(function* (input) {
      const current = yield* settings.getSettings.pipe(Effect.option);
      if (Option.isNone(current) || current.value.meshRelayEnabled !== true) return false;
      const pinned = yield* pinnedLinks(links);
      const keys = new Map(pinned.map((link) => [link.environmentId, link] as const));
      const statement = decodeJson(utf8Decoder.decode(input.statement));
      if (Option.isNone(statement)) return false;
      const verified = verifyMeshInitiatorHello(statement.value, {
        handshakeHash: input.handshakeHash,
        pinnedIdentityKey: (environmentId) => keys.get(environmentId)?.identityPublicKey,
      });
      if (!verified.ok) return false;
      const link = keys.get(verified.environmentId);
      if (link === undefined) return false;
      yield* paths.adoptInbound(link.fingerprint, input.channel);
      return true;
    }),
  });
});

/** The side that keeps channels to its relays. */
export const layer = Layer.effectDiscard(keepChannels);

/** The side that takes them, for the channel route. */
export const layerInbound = Layer.effect(MeshInbound, adoptChannels);
