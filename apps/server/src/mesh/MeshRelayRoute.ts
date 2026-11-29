// @effect-diagnostics nodeBuiltinImport:off - A relayed channel's streams go to the Node listener.
import * as NodeCrypto from "node:crypto";

import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as NodeSocket from "@effect/platform-node/NodeSocket";
import {
  MESH_RELAY_CALLER_HEADER,
  MESH_RELAY_HOPS_HEADER,
  MESH_RELAY_PROTOCOL,
  MESH_RELAY_REFUSED_HEADER,
  MESH_RELAY_ROUTE,
  MESH_RELAY_TARGET_HEADER,
  type MeshRelayRefusal,
} from "@t3tools/contracts";
import {
  createMeshRelayAdmissions,
  MESH_RELAY_DEFAULT_LIMITS,
  MESH_RELAY_MAX_HOPS,
  type MeshRelayLease,
  type MeshRelayLimits,
  normaliseMeshFingerprint,
} from "@t3tools/shared/mesh/relay";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import type * as Socket from "effect/socket/Socket";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import {
  makeRouteState,
  MeshChannelLimits,
  meshStreamOrigin,
  type RouteState,
  serveChannel,
} from "./MeshChannelRoute.ts";
import * as MeshIdentity from "./MeshIdentity.ts";
import * as MeshRelay from "./MeshRelay.ts";

const STATUS: Record<MeshRelayRefusal, number> = {
  relay_off: 403,
  not_linked: 401,
  unknown_target: 403,
  nested: 403,
  hop_limit: 403,
  limit: 429,
  unreachable: 502,
  private_network_only: 403,
  outside_channel: 403,
};

const CALLER = /^[A-Za-z0-9_-]{1,64}$/u;

/** An opaque name for a session here, so a target can count callers apart without learning it. */
const callerName = (sessionId: string) =>
  NodeCrypto.createHash("sha256").update(sessionId).digest("base64url").slice(0, 22);

const refuse = (refusal: MeshRelayRefusal) =>
  HttpServerResponse.text(refusal, {
    status: STATUS[refusal],
    headers: { [MESH_RELAY_REFUSED_HEADER]: refusal },
  });

/** Carries bytes one way until either side ends or the source's allowance is spent. */
const carry = Effect.fn("MeshRelay.carry")(
  function* (from: Socket.Reader, to: Socket.Writer, lease: MeshRelayLease) {
    while (true) {
      for (const chunk of yield* from.pull) {
        const bytes = typeof chunk === "string" ? new TextEncoder().encode(chunk) : chunk;
        if (!lease.spend(bytes.length)) return;
        yield* to.write(bytes);
      }
    }
  },
  (effect) => Effect.ignore(effect),
);

const relayOnward = Effect.fn("MeshRelay.relayOnward")(function* (
  relay: MeshRelay.MeshRelay["Service"],
  request: HttpServerRequest.HttpServerRequest,
  onwardTo: { readonly target: string; readonly hops: number; readonly caller: string },
  lease: MeshRelayLease,
  /** Completes when the carry must end: relaying turned off, or the caller's session gone. */
  ended: Effect.Effect<void>,
) {
  const { target, hops } = onwardTo;
  if (hops >= MESH_RELAY_MAX_HOPS) return refuse("hop_limit");
  // Only through the link pinned here at the target: no address or host comes from the caller.
  const onward = yield* relay
    .openStream({ via: target, target, hops: hops + 1, caller: onwardTo.caller })
    .pipe(Effect.result);
  // Nothing from the caller is read before the target has answered through its own channel.
  if (Result.isFailure(onward)) return refuse(onward.failure.refusal);
  const { socket: far, head } = onward.success;
  if (head.length > 0) far.unshift(head);
  yield* Effect.gen(function* () {
    const near = yield* request.upgrade;
    const farSocket = yield* NodeSocket.fromDuplex(Effect.succeed(far), {
      disableReconnects: true,
    });
    const [nearReader, nearWriter, farReader, farWriter] = yield* Effect.all([
      near.reader,
      near.writer,
      farSocket.reader,
      farSocket.writer,
    ]);
    yield* Effect.raceAll([
      carry(nearReader, farWriter, lease),
      carry(farReader, nearWriter, lease),
      ended,
    ]);
  }).pipe(Effect.scoped, Effect.ignoreCause, Effect.ensuring(Effect.sync(() => far.destroy())));
  return HttpServerResponse.empty();
});

const handler = Effect.fn("MeshRelay.handle")(function* (deps: {
  readonly admissions: ReturnType<typeof createMeshRelayAdmissions>;
  readonly auth: EnvironmentAuth.EnvironmentAuth["Service"];
  readonly sessions: SessionStore.SessionStore["Service"];
  readonly settings: ServerSettings.ServerSettingsService["Service"];
  readonly config: ServerConfig.ServerConfig["Service"];
  readonly channels: RouteState;
  readonly ownFingerprint: string;
  readonly relay: MeshRelay.MeshRelay["Service"];
}) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  if (request.headers.upgrade?.toLowerCase() !== MESH_RELAY_PROTOCOL) {
    return HttpServerResponse.text("Upgrade Required", {
      status: 426,
      headers: { upgrade: MESH_RELAY_PROTOCOL },
    });
  }
  const current = yield* deps.settings.getSettings.pipe(Effect.orElseSucceed(() => undefined));
  if (current?.linkedEnvironmentsEnabled !== true) {
    return HttpServerResponse.text("Not Found", { status: 404 });
  }
  const target = normaliseMeshFingerprint(request.headers[MESH_RELAY_TARGET_HEADER] ?? "");
  const hopsText = request.headers[MESH_RELAY_HOPS_HEADER] ?? "0";
  const hops = /^\d{1,2}$/u.test(hopsText) ? Number(hopsText) : undefined;
  if (target === undefined || hops === undefined) {
    return HttpServerResponse.text("Bad Request", { status: 400 });
  }
  // Only a linked machine's own session may ask: never a browser, a guest or no one.
  const connection = NodeHttpServerRequest.toIncomingMessage(request).socket;
  const origin = meshStreamOrigin(connection);
  // Only over a mesh channel this server answers, where linking off and unlinking reach it.
  if (origin === undefined) return refuse("outside_channel");
  const session = yield* deps.auth.authenticateMcpClient(request).pipe(Effect.option);
  if (Option.isNone(session) || !session.value.peerLink) return refuse("not_linked");
  // A request from inside a relayed channel would chain relays without a bound.
  if (origin?.relayed === true) return refuse("nested");
  const isTarget = target === deps.ownFingerprint;
  if (!isTarget && current.meshRelayEnabled !== true) return refuse("relay_off");
  // A relayed caller may be on no private network at all, so such a listener takes one only by
  // its owner's choice.
  const privateOnly = deps.config.privateNetworkOnly === true && current.meshRelayEnabled !== true;
  if (isTarget && privateOnly) return refuse("private_network_only");
  // What lets this machine take the request no longer holding ends what it took.
  const revoked = deps.settings.streamChanges.pipe(
    Stream.filter(
      (changed) =>
        !changed.linkedEnvironmentsEnabled ||
        (!changed.meshRelayEnabled && (!isTarget || deps.config.privateNetworkOnly === true)),
    ),
    Stream.take(1),
    Stream.runDrain,
  );
  const sessionId = session.value.sessionId;
  // A relay asking onward names its caller, so the callers behind it share its session's slots
  // and none takes them all. A session naming callers of its own gets no more than its share.
  const named = request.headers[MESH_RELAY_CALLER_HEADER];
  const caller = hops > 0 && named !== undefined && CALLER.test(named) ? named : undefined;
  const lease = deps.admissions.acquire(sessionId, caller);
  if (lease === undefined) return refuse("limit");
  // The session that asked going away ends what it holds, as relay or as target.
  const unlinked = deps.sessions.awaitInvalidation(sessionId).pipe(Effect.ignore);
  return yield* Effect.gen(function* () {
    const ended = Effect.raceFirst(unlinked, revoked);
    if (!isTarget) {
      return yield* relayOnward(
        deps.relay,
        request,
        { target, hops, caller: callerName(sessionId) },
        lease,
        ended,
      );
    }
    // Streams report the connection the request came on, the hop it came through, so every
    // check of a connection, the private-network gate's included, sees the same ends as it did.
    const addresses = {
      remoteAddress: connection.remoteAddress,
      remotePort: connection.remotePort,
      localAddress: connection.localAddress,
      localPort: connection.localPort,
    };
    // Admitted by the relay's own limits: no pool slot and no resumption ticket.
    yield* serveChannel(deps.channels, {
      request,
      clientAddress: "relayed",
      addresses,
      origin: { server: origin.server, relayed: true },
      release: () => {},
      authenticated: true,
      ticket: undefined,
    }).pipe(Effect.scoped, Effect.raceFirst(ended), Effect.ignoreCause);
    return HttpServerResponse.empty();
  }).pipe(Effect.ensuring(Effect.sync(() => lease.release())));
});

/**
 * The relay route. As the target it answers the inner channel itself; as a relay, which needs
 * `meshRelayEnabled`, it carries opaque bytes to an identity it pinned, within `limits`.
 */
export const layerWith = (limits: MeshRelayLimits) =>
  Layer.unwrap(
    Effect.gen(function* () {
      const clock = yield* Clock.Clock;
      const settings = yield* ServerSettings.ServerSettingsService;
      const deps = {
        admissions: createMeshRelayAdmissions(limits, () => clock.currentTimeMillisUnsafe()),
        auth: yield* EnvironmentAuth.EnvironmentAuth,
        sessions: yield* SessionStore.SessionStore,
        settings,
        config: yield* ServerConfig.ServerConfig,
        channels: yield* makeRouteState(
          yield* MeshChannelKey.MeshChannelKey,
          settings,
          yield* MeshChannelLimits,
          false,
        ),
        ownFingerprint: (yield* MeshIdentity.MeshIdentity).fingerprint.replaceAll("-", ""),
        relay: yield* MeshRelay.MeshRelay,
      };
      return HttpRouter.add("GET", MESH_RELAY_ROUTE, handler(deps));
    }),
  );

export const layer = layerWith(MESH_RELAY_DEFAULT_LIMITS);
