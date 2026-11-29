// @effect-diagnostics nodeBuiltinImport:off - A relay stream is an HTTP upgrade inside a channel.
import * as NodeHttp from "node:http";
import type * as NodeStream from "node:stream";

import {
  MESH_RELAY_CALLER_HEADER,
  MESH_RELAY_HOPS_HEADER,
  MESH_RELAY_PROTOCOL,
  MESH_RELAY_REFUSED_HEADER,
  MESH_RELAY_ROUTE,
  MESH_RELAY_TARGET_HEADER,
  MeshRelayRefusal,
} from "@t3tools/contracts";
import type { MeshChannel } from "@t3tools/shared/mesh/channel";
import { decodeMeshIdentityKey, meshIdentityFingerprint } from "@t3tools/shared/mesh/identity";
import { isMeshInitiatorError, openMeshInitiator } from "@t3tools/shared/mesh/initiator";
import { meshHostFingerprint, meshOriginFingerprint } from "@t3tools/shared/mesh/origin";
import { meshRelayRouteCandidate, normaliseMeshFingerprint } from "@t3tools/shared/mesh/relay";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

import * as PeerLinks from "../peer/PeerLinks.ts";
import { MeshChannelError, type MeshRoute } from "./MeshChannels.ts";
import * as MeshChannels from "./MeshChannels.ts";
import { meshSocketTransport, nodeMeshCrypto } from "./MeshSocketTransport.ts";
import { meshChannelFull, meshStreamFreed, MeshStreamSocket } from "./MeshStreamSocket.ts";

/**
 * Bounds the inner handshake to the target once the relay has handed over its stream, so a relay
 * that hands one over and then carries nothing is given up on like one that never answered.
 */
export const MeshRelayHandshakeDeadline = Context.Reference("t3/mesh/MeshRelay/HandshakeDeadline", {
  defaultValue: () => Duration.seconds(15),
});

/**
 * How long a relay has to hand over its stream: its own channel onward and the target's answer.
 * A relay past it is given up on and the next one tried.
 */
export const MeshRelayDeadline = Context.Reference("t3/mesh/MeshRelay/Deadline", {
  defaultValue: () => Duration.seconds(10),
});

/** The identity a channel must end at: the key pinned for the environment it means to reach. */
type MeshChannelTarget = Pick<MeshRoute, "environmentId" | "identityPublicKey">;
const EMPTY = new Uint8Array(0);

/** Why a relay gave no stream: what it said, or `unreachable` when it said nothing. */
export class MeshRelayError extends Schema.TaggedError<MeshRelayError>()("MeshRelayError", {
  refusal: MeshRelayRefusal,
}) {}

const refused = (refusal: MeshRelayRefusal) => new MeshRelayError({ refusal });
const isMeshRelayError = Schema.is(MeshRelayError);
const decodeRefusal = Schema.decodeUnknownOption(MeshRelayRefusal);

/** A link this machine pinned at an identity key: where a channel to it must end. */
export interface PinnedLink extends MeshChannelTarget {
  readonly fingerprint: string;
}

/** A byte stream the relay carries to the target, with the bytes that came with its `101`. */
export interface MeshRelayStream {
  readonly socket: NodeStream.Duplex;
  readonly head: Uint8Array;
}

/**
 * Sends the relay request as one HTTP upgrade inside `channel` once it has room under the stream
 * cap, and hands back the stream.
 */
export const upgradeInside = async (
  channel: MeshChannel,
  host: string,
  headers: Record<string, string>,
  /** Given up on: the request goes, and a stream handed over after is closed unread. */
  signal?: AbortSignal,
) => {
  // A full channel is waited on, as a request on it is, never met with its cap.
  while (meshChannelFull(channel)) await meshStreamFreed(channel);
  return upgradeWithRoom(channel, host, headers, signal);
};

const upgradeWithRoom = (
  channel: MeshChannel,
  host: string,
  headers: Record<string, string>,
  signal: AbortSignal | undefined,
) =>
  new Promise<MeshRelayStream>((resolve, reject) => {
    if (channel.closed || signal?.aborted === true) return reject(refused("unreachable"));
    const stream = new MeshStreamSocket(channel);
    // A reset reaches whoever reads the stream; unread, it must not crash the process.
    stream.on("error", () => {});
    stream.attach(channel.open("http", EMPTY, stream.handlers));
    const request = NodeHttp.request({
      method: "GET",
      host,
      path: MESH_RELAY_ROUTE,
      headers: { ...headers, connection: "Upgrade", upgrade: MESH_RELAY_PROTOCOL },
      createConnection: () => stream,
    });
    request.on("error", () => reject(refused("unreachable")));
    request.on("response", (response) => {
      response.resume();
      const said = decodeRefusal(response.headers[MESH_RELAY_REFUSED_HEADER]);
      reject(refused(Option.getOrElse(said, () => "unreachable" as const)));
    });
    request.on("upgrade", (_response, socket, head) => {
      if (signal?.aborted === true) return socket.destroy();
      resolve({ socket, head });
    });
    signal?.addEventListener("abort", () => request.destroy(), { once: true });
    request.end();
  });

export class MeshRelay extends Context.Service<
  MeshRelay,
  {
    /** The link this machine pinned at the identity of `fingerprint`, if it has one. */
    readonly pinned: (fingerprint: string) => Effect.Effect<Option.Option<PinnedLink>>;
    /**
     * Asks the linked machine `via` for a stream to the identity `target`, over the channel to
     * `via`'s pinned identity and with this machine's link token there. `hops` is how many relays
     * the request has passed through already.
     */
    readonly openStream: (input: {
      readonly via: string;
      readonly target: string;
      readonly hops: number;
      /** The caller this machine relays for, named opaquely, on an onward request. */
      readonly caller?: string;
    }) => Effect.Effect<MeshRelayStream, MeshRelayError>;
  }
>()("t3/mesh/MeshRelay") {}

/**
 * The links this machine pinned at an identity key, from what is stored: asking each peer whether
 * it answers, as `list` does, would probe every linked machine on every relay request.
 */
export const pinnedLinks = (links: PeerLinks.PeerLinks["Service"]) =>
  links.names.pipe(
    Effect.flatMap((names) =>
      Effect.forEach(names, (name) => links.get(name.environmentId), { concurrency: "unbounded" }),
    ),
    Effect.map((stored) =>
      stored.flatMap((found): ReadonlyArray<PinnedLink> => {
        if (Option.isNone(found)) return [];
        const link = found.value;
        if (link.meshIdentityKey === undefined) return [];
        const key = decodeMeshIdentityKey(link.meshIdentityKey);
        if (key === undefined) return [];
        const fingerprint = normaliseMeshFingerprint(meshIdentityFingerprint(key));
        return fingerprint === undefined
          ? []
          : [{ environmentId: link.environmentId, identityPublicKey: key, fingerprint }];
      }),
    ),
    Effect.orElseSucceed((): ReadonlyArray<PinnedLink> => []),
  );

const make = Effect.gen(function* () {
  const links = yield* PeerLinks.PeerLinks;
  const channels = yield* MeshChannels.MeshChannelPaths;
  const deadline = yield* MeshRelayDeadline;

  const pinned = (fingerprint: string) =>
    pinnedLinks(links).pipe(
      Effect.map((all) =>
        Option.fromNullishOr(
          all.find((link) => link.fingerprint === normaliseMeshFingerprint(fingerprint)),
        ),
      ),
    );

  const ask = Effect.fn("MeshRelay.ask")(function* (input: {
    readonly via: string;
    readonly target: string;
    readonly hops: number;
    readonly caller?: string;
  }) {
    const via = yield* pinned(input.via);
    if (Option.isNone(via)) return yield* refused("unknown_target");
    // Its own channel to `via`, direct or kept, opened before the link is resolved, so resolving
    // reuses it: a relay is never reached through another relay.
    const channel = yield* channels
      .channel(via.value.fingerprint, { relay: false })
      .pipe(Effect.mapError(() => refused("unreachable")));
    const resolved = yield* links
      .resolve(via.value.environmentId)
      .pipe(Effect.mapError(() => refused("unreachable")));
    // The token goes only into the channel to the identity pinned for that link.
    const named = meshOriginFingerprint(resolved.url);
    if (named === undefined || normaliseMeshFingerprint(named) !== via.value.fingerprint) {
      return yield* refused("unreachable");
    }
    const host = new URL(resolved.url).hostname;
    if (meshHostFingerprint(host) === undefined) return yield* refused("unreachable");
    return yield* Effect.tryPromise({
      try: (signal) =>
        upgradeInside(
          channel,
          host,
          {
            authorization: `Bearer ${resolved.token}`,
            [MESH_RELAY_TARGET_HEADER]: input.target.toLowerCase(),
            ...(input.hops > 0 ? { [MESH_RELAY_HOPS_HEADER]: String(input.hops) } : {}),
            ...(input.caller === undefined ? {} : { [MESH_RELAY_CALLER_HEADER]: input.caller }),
          },
          signal,
        ),
      catch: (error) => (isMeshRelayError(error) ? error : refused("unreachable")),
    });
  });

  const openStream: MeshRelay["Service"]["openStream"] = (input) =>
    ask(input).pipe(
      Effect.timeoutOrElse({
        duration: deadline,
        orElse: () => Effect.fail(refused("unreachable")),
      }),
    );

  return MeshRelay.of({ pinned, openStream });
});

// The most specific failure across the relays tried is the one reported.
const dialFailure = (failures: ReadonlyArray<MeshChannelError["failure"]>) =>
  new MeshChannelError({
    failure: failures.includes("identity_refused")
      ? "identity_refused"
      : failures.length > 0
        ? "unreachable"
        : "no_route",
  });

/**
 * Reaches identities with no direct route through the other machines this one pinned: one inner
 * channel to the target's own pinned identity, carried by the relay as opaque bytes. A relay whose
 * own channel is being opened is never used to reach itself, so dialling cannot recurse.
 */
const registerDialer = Effect.gen(function* () {
  const relay = yield* MeshRelay;
  const links = yield* PeerLinks.PeerLinks;
  const channels = yield* MeshChannels.MeshChannelPaths;
  const effectClock = yield* Clock.Clock;
  const handshakeDeadline = Duration.toMillis(yield* MeshRelayHandshakeDeadline);
  const context = yield* Effect.context<never>();
  const run = Effect.runPromiseWith(context);
  const viasOpening = new Set<string>();

  const dialer: MeshChannels.MeshRelayDialer = async (fingerprint, heard, onClosed, clock) => {
    const target = normaliseMeshFingerprint(fingerprint);
    if (target === undefined || viasOpening.has(target)) throw dialFailure([]);
    // A pinned key wins; an announced one is self-signed, and the inner handshake proves it.
    const ends = Option.orElse(await run(relay.pinned(target)), () => Option.fromNullishOr(heard));
    if (Option.isNone(ends)) throw dialFailure([]);
    const candidates = (await run(pinnedLinks(links)))
      .filter((link) => link.fingerprint !== target && !viasOpening.has(link.fingerprint))
      .flatMap((link) => meshRelayRouteCandidate(link.fingerprint) ?? []);
    const failures: Array<MeshChannelError["failure"]> = [];
    for (const candidate of candidates) {
      viasOpening.add(candidate.via);
      try {
        const opened = await run(
          relay.openStream({ via: candidate.via, target, hops: 0 }).pipe(Effect.result),
        );
        if (Result.isFailure(opened)) {
          failures.push("unreachable");
          continue;
        }
        const { socket, head } = opened.success;
        socket.on("error", () => {});
        // The inner handshake, bounded on the channels' clock: a relay that hands over a stream
        // and then carries nothing is given up on like one that never answered.
        const cancelDeadline = clock.after(handshakeDeadline, () =>
          socket.destroy(),
        );
        try {
          return await openMeshInitiator({
            transport: meshSocketTransport(socket, head),
            identityPublicKey: ends.value.identityPublicKey,
            environmentId: ends.value.environmentId,
            nowSeconds: Math.floor(effectClock.currentTimeMillisUnsafe() / 1000),
            crypto: nodeMeshCrypto,
            // A relay that stops carrying bytes closes nothing either, so relayed channels keep
            // alive as direct ones do, and a miss reports the route through that relay.
            every: clock.every,
            onMissed: () =>
              clock.onMissed({
                fingerprint: meshIdentityFingerprint(ends.value.identityPublicKey),
                url: candidate.key,
              }),
            // A relayed channel holds no slot at its target, so it is never drained or ticketed.
            onDrain: () => {},
            onTicket: () => {},
            onClose: (channel) => onClosed(channel),
          });
        } finally {
          cancelDeadline();
        }
      } catch (error) {
        failures.push(
          isMeshInitiatorError(error) &&
            (error.failure === "identity_refused" || error.failure === "certificate_expired")
            ? "identity_refused"
            : "unreachable",
        );
      } finally {
        viasOpening.delete(candidate.via);
      }
    }
    throw dialFailure(failures);
  };
  yield* channels.setRelay(dialer);
});

/** The relay client: what the relay route uses to go onward, and the dialer for this machine. */
export const layer = Layer.effectDiscard(registerDialer).pipe(
  Layer.provideMerge(Layer.effect(MeshRelay, make)),
);
