// @effect-diagnostics nodeBuiltinImport:off - A relayed channel's streams go to the Node listener.
import * as NodeHttp from "node:http";

import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as NodeSocket from "@effect/platform-node/NodeSocket";
import {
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
import * as Predicate from "effect/Predicate";
import * as Result from "effect/Result";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";
import type * as Socket from "effect/socket/Socket";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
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
};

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
  target: string,
  hops: number,
  lease: MeshRelayLease,
) {
  if (hops >= MESH_RELAY_MAX_HOPS) return refuse("hop_limit");
  // Only through the link pinned here at the target: no address or host comes from the caller.
  const onward = yield* relay
    .openStream({ via: target, target, hops: hops + 1 })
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
    yield* Effect.raceFirst(
      carry(nearReader, farWriter, lease),
      carry(farReader, nearWriter, lease),
    );
  }).pipe(Effect.scoped, Effect.ignoreCause, Effect.ensuring(Effect.sync(() => far.destroy())));
  return HttpServerResponse.empty();
});

const handler = Effect.fn("MeshRelay.handle")(function* (deps: {
  readonly admissions: ReturnType<typeof createMeshRelayAdmissions>;
  readonly auth: EnvironmentAuth.EnvironmentAuth["Service"];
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
  const session = yield* deps.auth.authenticateMcpClient(request).pipe(Effect.option);
  if (Option.isNone(session) || !session.value.peerLink) return refuse("not_linked");
  const connection = NodeHttpServerRequest.toIncomingMessage(request).socket;
  const origin = meshStreamOrigin(connection);
  // A request from inside a relayed channel would chain relays without a bound.
  if (origin?.relayed === true) return refuse("nested");
  const isTarget = target === deps.ownFingerprint;
  if (!isTarget && current.meshRelayEnabled !== true) return refuse("relay_off");
  // A relayed caller may be on no private network at all, so such a listener takes one only by
  // its owner's choice.
  const privateOnly = deps.config.privateNetworkOnly === true && current.meshRelayEnabled !== true;
  if (isTarget && privateOnly) return refuse("private_network_only");
  const lease = deps.admissions.acquire(session.value.sessionId);
  if (lease === undefined) return refuse("limit");
  return yield* Effect.gen(function* () {
    if (!isTarget) return yield* relayOnward(deps.relay, request, target, hops, lease);
    const listener = Predicate.hasProperty(connection, "server") ? connection.server : undefined;
    const server = origin?.server ?? (listener instanceof NodeHttp.Server ? listener : undefined);
    if (server === undefined) return HttpServerResponse.text("Not Found", { status: 404 });
    // Streams report no address: the caller is somewhere past the relay, never the relay itself.
    // Admitted by the relay's own limits, so it takes no slot in the channel route's pools.
    yield* serveChannel(deps.channels, {
      request,
      clientAddress: "relayed",
      addresses: {},
      origin: { server, relayed: true },
      release: () => {},
      authenticated: true,
      ticket: undefined,
    }).pipe(Effect.scoped, Effect.ignoreCause);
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
        settings,
        config: yield* ServerConfig.ServerConfig,
        channels: yield* makeRouteState(
          yield* MeshChannelKey.MeshChannelKey,
          settings,
          yield* MeshChannelLimits,
        ),
        ownFingerprint: (yield* MeshIdentity.MeshIdentity).fingerprint.replaceAll("-", ""),
        relay: yield* MeshRelay.MeshRelay,
      };
      return HttpRouter.add("GET", MESH_RELAY_ROUTE, handler(deps));
    }),
  );

export const layer = layerWith(MESH_RELAY_DEFAULT_LIMITS);
