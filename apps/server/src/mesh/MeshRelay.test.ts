// @effect-diagnostics nodeBuiltinImport:off - A compromised relay is modelled at its sockets.
import * as NodeStream from "node:stream";

import { NodeHttpServer } from "@effect/platform-node";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";
import { openMeshInitiator } from "@t3tools/shared/mesh/initiator";
import { MESH_KEEPALIVE_MAX_MISSES } from "@t3tools/shared/mesh/keepalive";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import {
  MESH_RELAY_CALLER_HEADER,
  MESH_RELAY_HOPS_HEADER,
  MESH_RELAY_TARGET_HEADER,
} from "@t3tools/contracts";
import { MESH_RELAY_DEFAULT_LIMITS } from "@t3tools/shared/mesh/relay";
import { expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import { meshSocketTransport, nodeMeshCrypto } from "./MeshSocketTransport.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import * as MeshChannelRoute from "./MeshChannelRoute.ts";
import * as MeshChannels from "./MeshChannels.ts";
import * as MeshRelay from "./MeshRelay.ts";
import {
  ask,
  countingTo,
  cuttableTo,
  entryAt,
  flipTagOfRecord,
  linkedLabels,
  machine,
  type Machine,
  NO_ROUTE,
  askInChannel,
  rawRelayRequest,
  refusal,
  relayingThrough,
  text,
  trust,
  watchedChunks,
} from "./MeshRelay.testkit.ts";

it.live("a machine with no route to another reaches it through a machine both trust", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      // A has heard C, but only at an address it cannot reach: the pairing goes through B.
      const { linked } = yield* trust(a, c, NO_ROUTE);
      expect(linked).toMatchObject({
        environmentId: c.descriptor.environmentId,
        urls: [meshOriginFor(c.fingerprint)],
        meshIdentityKey: Base64Url.encode(c.identity.publicKey),
      });
      expect(yield* linkedLabels(c)).toBe(2);

      const resolved = yield* a.links
        .resolve(c.descriptor.environmentId)
        .pipe(Effect.provide(a.context));
      const client = yield* HttpClient.HttpClient.pipe(Effect.provide(a.context));
      yield* client
        .execute(
          HttpClientRequest.get(`${resolved.url}/.well-known/t3/environment`).pipe(
            HttpClientRequest.bearerToken(resolved.token),
          ),
        )
        .pipe(Effect.provide(a.context));
      expect(yield* Ref.get(c.served.bearers)).toContain(`Bearer ${resolved.token}`);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay sees no pairing code, token or request, only ciphertext", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const seen: Array<Uint8Array> = [];
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true, relayClient: relayingThrough(seen) });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const { code } = yield* trust(a, c, NO_ROUTE);
      const resolved = yield* a.links
        .resolve(c.descriptor.environmentId)
        .pipe(Effect.provide(a.context));
      const wire = text(seen);
      expect(wire.length).toBeGreaterThan(0);
      for (const secret of [code, resolved.token, "Bearer", "/.well-known/t3", "/oauth"]) {
        expect(wire).not.toContain(secret);
      }
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay that alters one byte ends the channel before the target acts on it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const seen: Array<Uint8Array> = [];
      const c = yield* machine("c");
      // Record 0 is the first handshake message; record 1 is the first one sealed end to end.
      const b = yield* machine("b", {
        relayEnabled: true,
        relayClient: relayingThrough(seen, () => flipTagOfRecord(1)),
      });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const refused = yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "PeerLinkError" });
      expect(yield* linkedLabels(c)).toBe(1);
      expect(Option.isNone(yield* a.links.get(c.descriptor.environmentId))).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay that answers as the target itself cannot pass for it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const received: Array<Uint8Array> = [];
      const c = yield* machine("c");
      // It holds a static key certified by an identity of its own, naming C's environment.
      const impostorKey = yield* MeshChannelKey.makeCertified(
        generateMeshIdentityKeyPair(),
        c.descriptor.environmentId,
      );
      const certificate = yield* impostorKey.certificateRecord;
      const b = yield* machine("b", {
        relayEnabled: true,
        relayClient: (real) => ({
          ...real,
          openStream: () =>
            Effect.sync(() => {
              const [near, far] = NodeStream.duplexPair();
              far.on("data", (chunk: Uint8Array) => received.push(chunk));
              far.write(certificate);
              return { socket: near, head: new Uint8Array(0) };
            }),
        }),
      });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const refused = yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      expect(refused.message).toContain("did not prove the identity you approved");
      expect(received).toEqual([]);
      expect(yield* linkedLabels(c)).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay that hands over a stream and then carries nothing is given up on in time", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      // B answers with a stream that never carries a byte either way.
      const b = yield* machine("b", {
        relayEnabled: true,
        relayClient: (real) => ({
          ...real,
          openStream: () =>
            Effect.sync(() => ({ socket: NodeStream.duplexPair()[0], head: new Uint8Array(0) })),
        }),
      });
      const a = yield* machine("a", { handshakeDeadline: Duration.millis(300) });
      yield* trust(b, c);
      yield* trust(a, b);
      const failed = yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      expect(failed.message).toContain("did not answer");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay goes only to identities it pinned, never to one it has only heard", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const d = yield* machine("d");
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      // B pinned D, and has only heard C at a working address.
      yield* trust(b, d);
      const toC = yield* countingTo(c.served.url);
      b.heard.push(yield* entryAt(c, toC.url));
      yield* trust(a, b);
      expect(yield* refusal(a, b, c)).toBe("unknown_target");
      expect(toC.connections()).toBe(0);
      expect(yield* linkedLabels(c)).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay refuses a request past the hop limit, and one from inside a relayed channel", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // C relays too, so only the nesting check stops a second relay inside the first.
      const c = yield* machine("c", { relayEnabled: true });
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      yield* trust(c, b);
      expect(yield* refusal(a, b, c, 1)).toBe("hop_limit");
      // A's channel to C is relayed. A will not ask through it, and C refuses a request sent
      // from inside it, whatever it says of its hops.
      yield* trust(a, c, NO_ROUTE);
      expect(yield* refusal(a, c, b)).toBe("unreachable");
      const atC = yield* a.links
        .resolve(c.descriptor.environmentId)
        .pipe(Effect.provide(a.context));
      expect(yield* askInChannel(a, c, b, `Bearer ${atC.token}`, true)).toBe("nested");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay holds each source to its channels and bytes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", {
        relayEnabled: true,
        limits: { ...MESH_RELAY_DEFAULT_LIMITS, maxChannelsPerSource: 1 },
      });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const held = yield* ask(a, b, c);
      expect(yield* refusal(a, b, c)).toBe("limit");
      held.socket.destroy();

      const thrifty = yield* machine("thrifty", {
        relayEnabled: true,
        limits: {
          ...MESH_RELAY_DEFAULT_LIMITS,
          burstBytesPerSource: 2048,
          bytesPerSecondPerSource: 0,
        },
      });
      yield* trust(thrifty, c);
      yield* trust(a, thrifty);
      // With B unlinked, only the thrifty relay can carry the pairing, and it runs out first.
      yield* a.links.unlink(b.descriptor.environmentId).pipe(Effect.provide(a.context));
      yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      expect(yield* refusal(a, thrifty, c)).toBe("limit");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a machine relays nothing until its owner turns relaying on", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b");
      const a = yield* machine("a");
      expect((yield* b.served.settings.getSettings).meshRelayEnabled).toBe(false);
      yield* trust(b, c);
      yield* trust(a, b);
      expect(yield* refusal(a, b, c)).toBe("relay_off");
      yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      expect(yield* linkedLabels(c)).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay serves only a linked machine's own session", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true });
      yield* trust(b, c);
      const a = yield* machine("a");
      yield* trust(a, b);
      expect(yield* askInChannel(a, b, c, undefined)).toBe("not_linked");
      // An MCP client of B's own, such as an agent tool, is not a linked machine.
      const tool = yield* b.served.auth.issueMcpClientSession({
        label: "a tool",
        access: "auto",
        peerLink: false,
        client: { label: "a tool", deviceType: "bot" },
      });
      expect(yield* askInChannel(a, b, c, `Bearer ${tool.token}`)).toBe("not_linked");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a private-network machine takes relayed channels only once its owner allows them", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", { privateNetworkOnly: true });
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      expect(yield* refusal(b, c, c, 1)).toBe("private_network_only");
      yield* trust(a, c, NO_ROUTE).pipe(Effect.flip);
      yield* c.served.settings.updateSettings({ meshRelayEnabled: true });
      yield* trust(a, c, NO_ROUTE);
      expect(yield* linkedLabels(c)).toBe(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay asks no other linked machine whether it answers before relaying", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const d = yield* machine("d");
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(b, d);
      yield* trust(a, b);
      const before = yield* Ref.get(d.served.probes);
      const held = yield* ask(a, b, c);
      held.socket.destroy();
      expect(yield* Ref.get(d.served.probes)).toBe(before);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay route answers nothing outside a mesh channel, even with a linked token", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const resolved = yield* a.links
        .resolve(b.descriptor.environmentId)
        .pipe(Effect.provide(a.context));
      const target = c.fingerprint.replaceAll("-", "").toLowerCase();
      expect(yield* rawRelayRequest(b.served.url, target, `Bearer ${resolved.token}`)).toEqual({
        status: 403,
        refused: "outside_channel",
      });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live(
  "a private-network machine serves a relayed channel that came over its private network",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const c = yield* machine("c", { privateNetworkOnly: true, relayEnabled: true });
        const b = yield* machine("b", { relayEnabled: true });
        const a = yield* machine("a");
        yield* trust(b, c);
        yield* trust(a, b);
        yield* trust(a, c, NO_ROUTE);
        expect(yield* linkedLabels(c)).toBe(2);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay that never answers gives way to the next one within the deadline", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", {
        relayEnabled: true,
        relayClient: (real) => ({ ...real, openStream: () => Effect.never }),
      });
      const d = yield* machine("d", { relayEnabled: true });
      const a = yield* machine("a", { relayDeadline: Duration.seconds(1) });
      yield* trust(b, c);
      yield* trust(d, c);
      yield* trust(a, b);
      yield* trust(a, d);
      yield* trust(a, c, NO_ROUTE);
      expect(yield* linkedLabels(c)).toBe(3);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("one caller at its share of a target does not keep another caller out", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // B's share at C is two channels, and one caller behind B may hold only one of them.
      const c = yield* machine("c", {
        limits: { ...MESH_RELAY_DEFAULT_LIMITS, maxChannelsPerSource: 2, maxChannelsPerCaller: 1 },
      });
      const b = yield* machine("b", { relayEnabled: true });
      const a1 = yield* machine("a1");
      const a2 = yield* machine("a2");
      yield* trust(b, c);
      yield* trust(a1, b);
      yield* trust(a2, b);
      const held = yield* ask(a1, b, c);
      expect(yield* refusal(a1, b, c)).toBe("limit");
      const second = yield* ask(a2, b, c);
      held.socket.destroy();
      second.socket.destroy();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay goes onward only over a channel of its own, never through another relay", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const seen: Array<Uint8Array> = [];
      const c = yield* machine("c");
      const d = yield* machine("d", { relayEnabled: true, relayClient: relayingThrough(seen) });
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      const toC = yield* cuttableTo(c.served.url);
      yield* trust(d, c);
      yield* trust(b, c, toC.url);
      yield* trust(b, d);
      yield* trust(a, b);
      toC.cut();
      expect(yield* refusal(a, b, c)).toBe("unreachable");
      expect(seen).toEqual([]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** Opens a channel from `from` to `target` through `via`; `closed` completes when it closes. */
const liveChannelThrough = (
  from: Machine,
  via: Machine,
  target: Machine,
  notices: Array<string> = [],
) =>
  Effect.gen(function* () {
    const stream = yield* ask(from, via, target);
    const nowSeconds = Math.floor((yield* Clock.currentTimeMillis) / 1000);
    const closed = yield* Deferred.make<void>();
    const channel = yield* Effect.promise(() =>
      openMeshInitiator({
        transport: meshSocketTransport(stream.socket, stream.head),
        identityPublicKey: target.identity.publicKey,
        environmentId: target.descriptor.environmentId,
        nowSeconds,
        crypto: nodeMeshCrypto,
        every: () => () => {},
        onDrain: () => notices.push("drain"),
        onTicket: (ticket) => notices.push(`ticket ${ticket}`),
        onMissed: () => {},
        onClose: () => Deferred.doneUnsafe(closed, Effect.void),
      }),
    );
    return Object.assign(closed, { channel });
  });

it.live("a relayed channel ends when relaying is turned off or the caller is unlinked", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      // Each is a live channel to C through B, so only B ending the carry closes it in time.
      const firstClosed = Deferred.await(yield* liveChannelThrough(a, b, c));
      yield* b.served.settings.updateSettings({ meshRelayEnabled: false });
      yield* firstClosed;
      yield* b.served.settings.updateSettings({ meshRelayEnabled: true });
      const secondClosed = Deferred.await(yield* liveChannelThrough(a, b, c));
      // A unlinks B, which ends A's link session there.
      yield* a.links.unlink(b.descriptor.environmentId).pipe(Effect.provide(a.context));
      yield* secondClosed;
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live(
  "a private-network target ends the relayed channels it holds when relaying is turned off",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const c = yield* machine("c", { privateNetworkOnly: true, relayEnabled: true });
        const b = yield* machine("b", { relayEnabled: true });
        const a = yield* machine("a");
        yield* trust(b, c);
        yield* trust(a, b);
        // B goes on relaying, so only C ending the channel closes it, as it closes what C keeps.
        const closed = Deferred.await(yield* liveChannelThrough(a, b, c));
        yield* c.served.settings.updateSettings({ meshRelayEnabled: false });
        yield* closed;
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relay releases a caller's slot when its relayed channel ends", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", {
        relayEnabled: true,
        limits: { ...MESH_RELAY_DEFAULT_LIMITS, maxChannelsPerSource: 1 },
      });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const first = yield* ask(a, b, c);
      first.socket.destroy();
      // The whole link through B needs the slot the first channel held.
      yield* trust(a, c, NO_ROUTE);
      expect(yield* linkedLabels(c)).toBe(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live(
  "a relay stream handed over after the caller gave up is closed, not left holding a slot",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const gate = yield* Deferred.make<void>();
        const c = yield* machine("c");
        // B hands its stream over only once the test lets it, long after A's deadline.
        const b = yield* machine("b", {
          relayEnabled: true,
          limits: { ...MESH_RELAY_DEFAULT_LIMITS, maxChannelsPerSource: 1 },
          relayClient: (real) => ({
            ...real,
            openStream: (input) =>
              real.openStream(input).pipe(Effect.tap(() => Deferred.await(gate))),
          }),
        });
        const a = yield* machine("a", { relayDeadline: Duration.millis(500) });
        yield* trust(b, c);
        yield* trust(a, b);
        expect(yield* refusal(a, b, c)).toBe("unreachable");
        yield* Deferred.succeed(gate, undefined);
        // With the late stream closed, B's one slot for A is free again.
        const again = yield* ask(a, b, c);
        again.socket.destroy();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relayed channel at its target is a trusted one: no drain, no ticket", () =>
  Effect.scoped(
    Effect.gen(function* () {
      // C's anonymous lifetime is cut once the links are made, so an anonymous channel drains
      // at once; a trusted one never does, and a relayed one is not given a ticket either.
      const defaults = MeshChannelRoute.MeshChannelLimits.defaultValue();
      const anonymous: Mutable<typeof defaults.anonymous> = { ...defaults.anonymous };
      const c = yield* machine("c", { channelLimits: { anonymous } });
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      anonymous.lifetime = Duration.millis(1);
      anonymous.drainGrace = Duration.zero;
      const notices: Array<string> = [];
      const firstClosed = yield* liveChannelThrough(a, b, c, notices);
      // A second channel through the same hops takes several round trips: long past the lifetime,
      // by which an anonymous first would have drained and closed.
      const second: Array<string> = [];
      yield* Effect.asVoid(liveChannelThrough(a, b, c, second));
      expect([...notices, ...second]).toEqual([]);
      expect(yield* Deferred.isDone(firstClosed)).toBe(false);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

type Mutable<T> = { -readonly [K in keyof T]: T[K] };

const isRelayError = Schema.is(MeshRelay.MeshRelayError);

it.live("a relayed channel ends when its target ends the relay's link session", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      const closed = yield* liveChannelThrough(a, b, c);
      for (const session of yield* c.served.linkedSessions) {
        yield* c.served.auth.revokeSession(session.sessionId);
      }
      yield* Deferred.await(closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a caller naming callers behind it gets no more than its own share at a target", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", {
        limits: { ...MESH_RELAY_DEFAULT_LIMITS, maxChannelsPerSource: 2, maxChannelsPerCaller: 1 },
      });
      const a = yield* machine("a");
      yield* trust(a, c);
      const atC = yield* a.links
        .resolve(c.descriptor.environmentId)
        .pipe(Effect.provide(a.context));
      const bearer = `Bearer ${atC.token}`;
      const asks = (extra: Record<string, string>) =>
        askInChannel(a, c, c, bearer, false, extra, true);
      // Asking directly, a caller name means nothing: both of its two slots are its own.
      expect(yield* asks({ [MESH_RELAY_CALLER_HEADER]: "x1" })).toBe("taken");
      expect(yield* asks({ [MESH_RELAY_CALLER_HEADER]: "x1" })).toBe("taken");
      expect(yield* asks({})).toBe("limit");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("callers named behind a relay share its slots, and none holds more than its own", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c", {
        limits: { ...MESH_RELAY_DEFAULT_LIMITS, maxChannelsPerSource: 2, maxChannelsPerCaller: 1 },
      });
      const a = yield* machine("a");
      yield* trust(a, c);
      const atC = yield* a.links
        .resolve(c.descriptor.environmentId)
        .pipe(Effect.provide(a.context));
      const asks = (caller: string) =>
        askInChannel(
          a,
          c,
          c,
          `Bearer ${atC.token}`,
          false,
          {
            [MESH_RELAY_HOPS_HEADER]: "1",
            [MESH_RELAY_CALLER_HEADER]: caller,
          },
          true,
        );
      expect(yield* asks("x1")).toBe("taken");
      expect(yield* asks("x1")).toBe("limit");
      expect(yield* asks("x2")).toBe("taken");
      // However many callers it names, the session holds no more than its share.
      expect(yield* asks("x3")).toBe("limit");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a channel through a relay keeps alive as a direct one does", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const watched = watchedChunks();
      const c = yield* machine("c");
      const b = yield* machine("b", {
        relayEnabled: true,
        relayClient: relayingThrough(watched.chunks),
      });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      yield* trust(a, c, NO_ROUTE);
      // C offered keepalives, so A's channel through B ticks. The first tick only marks the
      // linking traffic as heard; the next, on a quiet channel, sends a PING across B.
      expect(a.relayedTicks.length).toBe(1);
      for (const tick of a.relayedTicks) tick();
      const quiet = watched.nextWithin(2_000);
      for (const tick of a.relayedTicks) tick();
      expect(yield* quiet).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a machine says it relays only while relaying and linking are both on", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine("b", { relayEnabled: true });
      const client = yield* HttpClient.HttpClient.pipe(Effect.provide(b.context));
      const says = client.get(`${b.served.url}/.well-known/t3/environment`).pipe(
        Effect.flatMap((response) => response.json),
        Effect.map((body) => JSON.stringify(body).includes('"meshRelay":true')),
        Effect.orDie,
      );
      expect(yield* says).toBe(true);
      yield* b.served.settings.updateSettings({ linkedEnvironmentsEnabled: false });
      expect(yield* says).toBe(false);
      yield* b.served.settings.updateSettings({ linkedEnvironmentsEnabled: true });
      expect(yield* says).toBe(true);
      yield* b.served.settings.updateSettings({ meshRelayEnabled: false });
      expect(yield* says).toBe(false);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live(
  "a relayed channel that stops answering keepalives reports the route through its relay",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        let silent = false;
        const c = yield* machine("c");
        // Once silenced, B carries nothing either way, as a relay gone dark does.
        const b = yield* machine("b", {
          relayEnabled: true,
          relayClient: relayingThrough([], () => (chunk) => (silent ? new Uint8Array(0) : chunk)),
        });
        const a = yield* machine("a");
        // Read from before anything is linked, so the report cannot come before the reader.
        const failure = yield* Context.get(a.context, MeshChannels.MeshChannels).routeFailures.pipe(
          Stream.take(1),
          Stream.runCollect,
          Effect.forkScoped,
        );
        yield* trust(b, c);
        yield* trust(a, b);
        yield* trust(a, c, NO_ROUTE);
        silent = true;
        for (let tick = 0; tick <= MESH_KEEPALIVE_MAX_MISSES + 1; tick += 1) {
          for (const each of a.relayedTicks) each();
        }
        const [reported] = yield* Fiber.join(failure);
        // The route that failed is the relay's, not the target's addresses, which never answered.
        expect(reported).toEqual({
          fingerprint: c.fingerprint,
          url: `relay:${b.fingerprint.replaceAll("-", "").toUpperCase()}`,
        });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.live("a relayed channel at its target is given no ticket when a credential shows on it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const c = yield* machine("c");
      const b = yield* machine("b", { relayEnabled: true });
      const a = yield* machine("a");
      yield* trust(b, c);
      yield* trust(a, b);
      yield* trust(a, c, NO_ROUTE);
      const atC = yield* a.links
        .resolve(c.descriptor.environmentId)
        .pipe(Effect.provide(a.context));
      const notices: Array<string> = [];
      const live = yield* liveChannelThrough(a, b, c, notices);
      // A's own credential at C, shown inside the relayed channel: C reads it before refusing the
      // nested relay, and on a channel C admitted itself that would earn a ticket, which goes out
      // before the refusal does.
      const refused = yield* Effect.tryPromise({
        try: () =>
          MeshRelay.upgradeInside(live.channel, new URL(atC.url).hostname, {
            authorization: `Bearer ${atC.token}`,
            [MESH_RELAY_TARGET_HEADER]: b.fingerprint.replaceAll("-", "").toLowerCase(),
          }),
        catch: (cause) => (isRelayError(cause) ? cause.refusal : "unreachable"),
      }).pipe(Effect.flip);
      expect(refused).toBe("nested");
      expect(notices).toEqual([]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
