// @effect-diagnostics nodeBuiltinImport:off - A tap sees what the network sees.
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";
import * as NodeTimers from "node:timers";
import * as NodeTls from "node:tls";

import { NodeHttpServer } from "@effect/platform-node";
import {
  acceptMeshInitiator,
  createMeshChannel,
  createMeshRecordReader,
  MESH_FEATURE_RESUME,
  type MeshChannel,
} from "@t3tools/shared/mesh/channel";
import { MESH_MAX_STREAMS } from "@t3tools/shared/mesh/mux";
import {
  meshIdentityFingerprint,
  signMeshStaticKeyCertificate,
} from "@t3tools/shared/mesh/identity";
import {
  generateMeshIdentityKeyPair,
  generateNoiseKeyPair,
} from "@t3tools/shared/mesh/keys.testkit";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import { meshEarlyFirstMessage } from "@t3tools/shared/mesh/resumption";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";
import * as Duration from "effect/Duration";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";

import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import { nodeMeshCrypto } from "./MeshCrypto.ts";
import { MeshChannelLimits } from "./MeshChannelRoute.ts";
import {
  certified,
  entryFor,
  linking as linking_,
  meshSettings,
  persistentState,
  serveMachine,
  trust,
  cutCount,
  holdEntered,
  rawChannel,
  requestOver,
  withIdentity,
} from "./MeshChannel.testkit.ts";

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
const linking = linking_(laptop);

/** Every byte between two machines, each way, as anyone on the network could record it. */
const tapTo = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<{
          readonly url: string;
          readonly sent: Array<Buffer>;
          readonly received: Array<Buffer>;
          readonly server: NodeNet.Server;
          readonly sockets: Set<NodeNet.Socket>;
        }>((resolve) => {
          const target = new URL(url);
          const sent: Array<Buffer> = [];
          const received: Array<Buffer> = [];
          const sockets = new Set<NodeNet.Socket>();
          const server = NodeNet.createServer((client) => {
            const upstream = NodeNet.connect(Number(target.port), target.hostname);
            for (const socket of [client, upstream]) {
              sockets.add(socket);
              socket.on("error", () => {});
              socket.on("close", () => {
                client.destroy();
                upstream.destroy();
              });
            }
            client.on("data", (chunk: Buffer) => {
              sent.push(chunk);
              upstream.write(chunk);
            });
            upstream.on("data", (chunk: Buffer) => {
              received.push(chunk);
              client.write(chunk);
            });
          });
          server.listen(0, "127.0.0.1", () => {
            const address = server.address();
            const port = typeof address === "object" && address !== null ? address.port : 0;
            resolve({ url: `http://127.0.0.1:${port}/`, sent, received, server, sockets });
          });
        }),
    ),
    (tap) =>
      Effect.sync(() => {
        for (const socket of tap.sockets) socket.destroy();
        tap.server.close();
      }),
  );

const concatenated = (chunks: ReadonlyArray<Buffer>) => Buffer.concat(chunks).toString("latin1");

it.effect(
  "trusts a discovered machine through the channel, and nothing on the wire reads in clear",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const identity = generateMeshIdentityKeyPair();
        const b = yield* serveMachine({
          descriptor: withIdentity(box, identity),
          proof: identity,
          channel: certified(identity, box.environmentId),
        });
        const tap = yield* tapTo(b.url);
        const a = yield* linking;
        const entry = yield* entryFor(box, identity, tap.url);
        const { linked, code } = yield* trust(a, entry, b);
        const fingerprint = meshIdentityFingerprint(identity.publicKey);
        expect(linked).toMatchObject({
          environmentId: box.environmentId,
          urls: [meshOriginFor(fingerprint)],
          meshIdentityKey: Base64Url.encode(identity.publicKey),
        });
        expect((yield* b.linkedSessions).length).toBe(1);

        // Link traffic follows the link into the channel, its token included.
        const resolved = yield* a.links.resolve(box.environmentId).pipe(Effect.provide(a.context));
        const client = yield* HttpClient.HttpClient.pipe(Effect.provide(a.context));
        yield* client
          .execute(
            HttpClientRequest.get(`${resolved.url}/.well-known/t3/environment`).pipe(
              HttpClientRequest.bearerToken(resolved.token),
            ),
          )
          .pipe(Effect.provide(a.context));
        expect(yield* Ref.get(b.bearers)).toContain(`Bearer ${resolved.token}`);

        // The tap carried all of it, and none of it is readable there.
        const wire = concatenated([...tap.sent, ...tap.received]);
        expect(wire.length).toBeGreaterThan(0);
        expect(wire).not.toContain(code);
        expect(wire).not.toContain(resolved.token);
        expect(wire).not.toContain("/oauth/mcp");
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a relay that answers proofs for the real machine still gets no pairing code", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      // It copied the real machine's public key and can have the real machine sign any proof, but
      // holds only a static key the real identity never certified.
      const relay = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(generateMeshIdentityKeyPair(), box.environmentId),
      });
      const a = yield* linking;
      const entry = yield* entryFor(box, identity, relay.url);
      const refused = yield* trust(a, entry, relay).pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "PeerLinkError", reason: "unreachable" });
      expect(refused.message).toContain("did not prove the identity you approved");
      expect(yield* relay.linkedSessions).toEqual([]);
      expect(yield* Ref.get(relay.probes)).toBe(0);
      expect(Option.isNone(yield* a.links.get(box.environmentId))).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a server presenting the real machine's certificate cannot finish the handshake", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const realStatic = generateNoiseKeyPair();
      // The copied certificate names the real static key, which this server does not hold.
      const copied = MeshChannelKey.make(generateNoiseKeyPair(), (_ownKey, notAfter) =>
        signMeshStaticKeyCertificate({
          identityPrivateKey: identity.privateKey,
          environmentId: box.environmentId,
          staticPublicKey: realStatic.publicKey,
          notAfter,
        }),
      );
      const impostor = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: copied,
      });
      const a = yield* linking;
      const entry = yield* entryFor(box, identity, impostor.url);
      const refused = yield* trust(a, entry, impostor).pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "PeerLinkError", reason: "unreachable" });
      expect(yield* impostor.linkedSessions).toEqual([]);
      expect(yield* Ref.get(impostor.probes)).toBe(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** Sends `bytes` to `url` as a new connection; resolves with the records that came back. */
const replay = (url: string, bytes: Buffer) =>
  Effect.promise(
    () =>
      new Promise<{ readonly records: number; readonly closed: boolean }>((resolve) => {
        const target = new URL(url);
        const socket = NodeNet.connect(Number(target.port), target.hostname);
        const split = createMeshRecordReader();
        let headDone = false;
        let pending = Buffer.alloc(0);
        let records = 0;
        socket.on("error", () => {});
        socket.on("close", () => resolve({ records, closed: true }));
        socket.on("data", (chunk: Buffer) => {
          if (!headDone) {
            pending = Buffer.concat([pending, chunk]);
            const end = pending.indexOf("\r\n\r\n");
            if (end === -1) return;
            headDone = true;
            chunk = pending.subarray(end + 4);
          }
          records += split.push(chunk).length;
          // The certificate and the handshake reply; a third would answer a replayed request.
          if (records > 2) {
            socket.destroy();
            resolve({ records, closed: false });
          }
        });
        socket.write(bytes);
      }),
  );

it.effect("a recorded channel replayed to the machine runs none of its requests again", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
      });
      const tap = yield* tapTo(b.url);
      const a = yield* linking;
      yield* trust(a, yield* entryFor(box, identity, tap.url), b);
      const probes = yield* Ref.get(b.probes);
      expect(probes).toBeGreaterThan(0);

      const answered = yield* replay(b.url, Buffer.concat(tap.sent));
      expect(answered).toEqual({ records: 2, closed: true });
      expect(yield* Ref.get(b.probes)).toBe(probes);
      expect((yield* b.linkedSessions).length).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a machine proving a new identity is refused before any pairing code is sent", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const first = generateMeshIdentityKeyPair();
      const b = yield* serveMachine({
        descriptor: withIdentity(box, first),
        proof: first,
        channel: certified(first, box.environmentId),
      });
      const a = yield* linking;
      yield* trust(a, yield* entryFor(box, first, b.url), b);
      // Reinstalled: the same environment, a new identity whose own channel is genuine.
      const second = generateMeshIdentityKeyPair();
      const reinstalled = yield* serveMachine({
        descriptor: withIdentity(box, second),
        proof: second,
        channel: certified(second, box.environmentId),
      });
      const changed = yield* trust(
        a,
        yield* entryFor(box, second, reinstalled.url),
        reinstalled,
      ).pipe(Effect.flip);
      expect(changed).toMatchObject({ _tag: "PeerLinkError", reason: "identity_changed" });
      expect(yield* reinstalled.linkedSessions).toEqual([]);
      expect(Option.getOrUndefined(yield* a.links.get(box.environmentId))?.meshIdentityKey).toBe(
        Base64Url.encode(first.publicKey),
      );
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a machine without the channel is refused, and nothing is sent to it in clear", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const older = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: undefined,
      });
      const a = yield* linking;
      const refused = yield* trust(a, yield* entryFor(box, identity, older.url), older).pipe(
        Effect.flip,
      );
      expect(refused).toMatchObject({ _tag: "PeerLinkError", reason: "needs_encrypted_channel" });
      expect(yield* older.linkedSessions).toEqual([]);
      expect(yield* Ref.get(older.probes)).toBe(0);
      expect(Option.isNone(yield* a.links.get(box.environmentId))).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

// Live: a refused probe retries after a second of real time.
it.live("a mesh address links only at the identity it names", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
      });
      const a = yield* linking;
      const pairing = yield* b.auth.issuePairingCredential();
      const other = meshIdentityFingerprint(generateMeshIdentityKeyPair().publicKey);
      for (const expectedFingerprint of [undefined, other]) {
        const refused = yield* a.links
          .link({
            url: meshOriginFor(meshIdentityFingerprint(identity.publicKey)),
            pairingCode: pairing.credential,
            access: "auto",
            ...(expectedFingerprint === undefined ? {} : { expectedFingerprint }),
          })
          .pipe(Effect.provide(a.context), Effect.flip);
        expect(refused.reason).toBe("pairing_rejected");
      }
      expect(yield* b.linkedSessions).toEqual([]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

// Live: a refused probe retries after a second of real time.
it.live("a mesh address with no route heard here is unreachable, and sends nothing", () =>
  Effect.gen(function* () {
    const a = yield* linking;
    const fingerprint = meshIdentityFingerprint(generateMeshIdentityKeyPair().publicKey);
    // Whatever fetch a request would otherwise use: a mesh host must never reach it.
    const reached: Array<string> = [];
    const platform = yield* FetchHttpClient.Fetch;
    const recording: typeof globalThis.fetch = (input, init) => {
      reached.push(String(input instanceof Request ? input.url : input));
      return platform(input, init);
    };
    const refused = yield* a.links
      .link({
        url: meshOriginFor(fingerprint),
        pairingCode: "a-code",
        access: "auto",
        expectedFingerprint: fingerprint,
      })
      .pipe(
        Effect.provide(a.context),
        Effect.provideService(FetchHttpClient.Fetch, recording),
        Effect.flip,
      );
    expect(refused.reason).toBe("unreachable");
    expect(reached.filter((url) => url.includes(".t3-mesh.invalid"))).toEqual([]);
  }).pipe(Effect.scoped),
);

it.effect(
  "a machine with linking off is told apart from a busy one, and neither is sent a code",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const identity = generateMeshIdentityKeyPair();
        const settings = yield* meshSettings;
        const b = yield* serveMachine({
          descriptor: withIdentity(box, identity),
          proof: identity,
          channel: certified(identity, box.environmentId),
          settings: settings.layer,
          limits: { anonymous: { ...MeshChannelLimits.defaultValue().anonymous, maxPerSource: 1 } },
        });
        const a = yield* linking;
        const entry = yield* entryFor(box, identity, b.url);
        yield* settings.setLinking(false);
        const off = yield* trust(a, entry, b).pipe(Effect.flip);
        expect(off).toMatchObject({ reason: "needs_encrypted_channel" });
        expect(off.message).toContain("Linked environments is off there");
        yield* settings.setLinking(true);
        // The one slot this source has is taken, so the route answers 503.
        const held = yield* rawChannel(b.url, identity, box.environmentId);
        expect(held.channel).toBeDefined();
        const busy = yield* trust(a, entry, b).pipe(Effect.flip);
        expect(busy).toMatchObject({ reason: "unreachable" });
        expect(busy.message).toContain("is busy");
        expect(yield* b.linkedSessions).toEqual([]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a Request sent to a mesh origin keeps its method, headers and body", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
      });
      const a = yield* linking;
      const entry = yield* entryFor(box, identity, b.url);
      yield* a.channels.setRoutes(() => [entry]);
      const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
      const response = yield* Effect.promise(() =>
        meshFetch(
          new Request(`${meshOriginFor(entry.fingerprint)}/test/echo`, {
            method: "POST",
            headers: { "content-type": "text/plain" },
            body: "the body",
          }),
        ).then((answer) => answer.json()),
      );
      expect(response).toEqual({ method: "POST", body: "the body" });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a trusted link reaches its machine with discovery silent, and unlinking ends it there",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const identity = generateMeshIdentityKeyPair();
        const b = yield* serveMachine({
          descriptor: withIdentity(box, identity),
          proof: identity,
          channel: certified(identity, box.environmentId),
        });
        const state = yield* persistentState;
        const before = yield* linking_(laptop, state);
        yield* trust(before, yield* entryFor(box, identity, b.url), b);
        // After a restart nothing is heard and no channel is open: only the link remembers a route.
        const a = yield* linking_(laptop, state);
        const resolved = yield* a.links.resolve(box.environmentId).pipe(Effect.provide(a.context));
        expect(resolved.url).toBe(meshOriginFor(meshIdentityFingerprint(identity.publicKey)));
        const unlinked = yield* a.links.unlink(box.environmentId).pipe(Effect.provide(a.context));
        expect(unlinked).toEqual({ removed: true, endedThere: true });
        expect(yield* b.linkedSessions).toEqual([]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a mesh request with no channel fails, never handed to the fetch it would fall back to",
  () =>
    Effect.gen(function* () {
      const a = yield* linking;
      const fingerprint = meshIdentityFingerprint(generateMeshIdentityKeyPair().publicKey);
      const reached: Array<string> = [];
      const fallback: typeof globalThis.fetch = (input) => {
        reached.push(String(input instanceof Request ? input.url : input));
        return Promise.resolve(new Response("in clear"));
      };
      const meshFetch = a.channels.fetchVia(fallback);
      const failed = yield* Effect.promise(() =>
        meshFetch(`${meshOriginFor(fingerprint)}/.well-known/t3/environment`).then(
          () => "answered",
          () => "failed",
        ),
      );
      expect(failed).toBe("failed");
      expect(reached).toEqual([]);
      // Anything off the mesh goes to the fallback unchanged.
      yield* Effect.promise(() => meshFetch("http://127.0.0.1:1/"));
      expect(reached).toEqual(["http://127.0.0.1:1/"]);
    }).pipe(Effect.scoped),
);

it.effect(
  "the mesh client keeps a caller's fetch for other hosts, and routes mesh hosts from any fiber",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const identity = generateMeshIdentityKeyPair();
        const b = yield* serveMachine({
          descriptor: withIdentity(box, identity),
          proof: identity,
          channel: certified(identity, box.environmentId),
        });
        const a = yield* linking;
        const entry = yield* entryFor(box, identity, b.url);
        yield* a.channels.setRoutes(() => [entry]);
        const client = yield* HttpClient.HttpClient.pipe(Effect.provide(a.context));
        const reached: Array<string> = [];
        const platform = yield* FetchHttpClient.Fetch;
        const recording: typeof globalThis.fetch = (input, init) => {
          reached.push(String(input instanceof Request ? input.url : input));
          return platform(input, init);
        };
        // A caller that swaps in its own fetch keeps it for every host off the mesh.
        yield* client
          .get(`${b.url}/.well-known/t3/environment`)
          .pipe(Effect.provideService(FetchHttpClient.Fetch, recording));
        expect(reached).toEqual([`${b.url}/.well-known/t3/environment`]);
        // A mesh request made in a fiber that never saw the mesh fetch still goes through the channel.
        const response = yield* client
          .get(`${meshOriginFor(entry.fingerprint)}/.well-known/t3/environment`)
          .pipe(
            Effect.provideService(FetchHttpClient.Fetch, recording),
            Effect.forkDetach,
            Effect.flatMap(Fiber.join),
          );
        expect(response.status).toBe(200);
        expect(reached.filter((url) => url.includes(".t3-mesh.invalid"))).toEqual([]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("requests through the mesh fetch carry on past an anonymous channel's lifetime", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
      });
      const a = yield* linking;
      const entry = yield* entryFor(box, identity, b.url);
      yield* a.channels.setRoutes(() => [entry]);
      const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
      const limits = MeshChannelLimits.defaultValue().anonymous;
      // Inside every idle window, and well past the lifetime and its grace.
      const step = Duration.millis(Duration.toMillis(limits.idleLimit) / 2);
      const until = Duration.toMillis(Duration.sum(limits.lifetime, limits.drainGrace)) * 2;
      for (let elapsed = 0; elapsed < until; elapsed += Duration.toMillis(step)) {
        const status = yield* Effect.promise(() =>
          meshFetch(`${meshOriginFor(entry.fingerprint)}/.well-known/t3/environment`).then(
            (response) => response.status,
            () => 0,
          ),
        );
        expect(status).toBe(200);
        yield* TestClock.adjust(step);
      }
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a linked machine's next channel gets past a full anonymous pool on its ticket", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
        limits: {
          anonymous: { ...MeshChannelLimits.defaultValue().anonymous, maxOpen: 1, maxPerSource: 1 },
        },
      });
      const tap = yield* tapTo(b.url);
      const a = yield* linking;
      const entry = yield* entryFor(box, identity, tap.url);
      // A dead address first: the ticket waits for the one that answers.
      yield* a.channels.setRoutes(() => [{ ...entry, urls: ["http://127.0.0.1:1/", tap.url] }]);
      const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
      const session = yield* b.auth.issueMcpClientSession({
        label: "T3 Code · Laptop",
        access: "read-only",
        peerLink: true,
        client: { deviceType: "bot" },
      });
      const authenticated = () =>
        meshFetch(`${meshOriginFor(entry.fingerprint)}/test/authenticated`, {
          headers: { authorization: `Bearer ${session.token}` },
        }).then(
          (response) => response.status,
          () => 0,
        );
      expect(yield* Effect.promise(authenticated)).toBe(200);
      // The ticket notice has crossed once a second request on the channel is answered.
      expect(yield* Effect.promise(authenticated)).toBe(200);
      // The channel drops, and something else takes the only anonymous slot.
      const dropped = [...tap.sockets];
      for (const socket of dropped) socket.destroy();
      yield* Effect.promise(() =>
        Promise.all(
          dropped.map(
            (socket) => new Promise<void>((resolve) => socket.once("close", () => resolve())),
          ),
        ),
      );
      const squatter = yield* rawChannel(b.url, identity, box.environmentId);
      expect(squatter.channel).toBeDefined();
      expect(yield* Effect.promise(authenticated)).toBe(200);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a mesh request on https or a port is refused, never handed to the platform's fetch",
  () =>
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
      });
      const a = yield* linking;
      const entry = yield* entryFor(box, identity, b.url);
      yield* a.channels.setRoutes(() => [entry]);
      const fingerprint = entry.fingerprint;
      const reached: Array<string> = [];
      const meshFetch = a.channels.fetchVia((input) => {
        reached.push(String(input instanceof Request ? input.url : input));
        return Promise.resolve(new Response("in clear"));
      });
      const host = new URL(meshOriginFor(fingerprint)).host;
      for (const url of [`https://${host}/`, `http://${host}:8080/`]) {
        const outcome = yield* Effect.promise(() =>
          meshFetch(url).then(
            () => "answered",
            () => "refused",
          ),
        );
        expect(outcome).toBe("refused");
      }
      expect(reached).toEqual([]);
      // The same machine, by its plain mesh origin, answers: the refusals were the guard's.
      const plain = yield* Effect.promise(() =>
        meshFetch(`${meshOriginFor(fingerprint)}/.well-known/t3/environment`).then(
          (response) => response.status,
        ),
      );
      expect(plain).toBe(200);
    }).pipe(Effect.scoped, Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a drained channel with a stream still open closes as soon as that stream ends", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const anonymous = MeshChannelLimits.defaultValue().anonymous;
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
        limits: { anonymous: { ...anonymous, idleLimit: Duration.days(1) }, features: 0 },
      });
      const tap = yield* tapTo(b.url);
      const a = yield* linking;
      const entry = yield* entryFor(box, identity, tap.url);
      yield* a.channels.setRoutes(() => [entry]);
      const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
      const origin = meshOriginFor(entry.fingerprint);
      // Held past the lifetime by a second, well inside the drain grace.
      const holdMs = Duration.toMillis(anonymous.lifetime) + 1_000;
      const entered = holdEntered("drained-stream");
      const held = meshFetch(`${origin}/test/hold?ms=${holdMs}&id=drained-stream`).then(
        (response) => response.status,
        () => 0,
      );
      yield* Effect.promise(() => entered);
      const [first] = tap.sockets;
      if (first === undefined) return yield* Effect.die("no connection");
      const closing = new Promise<void>((resolve) => first.once("close", () => resolve()));
      yield* TestClock.adjust(anonymous.lifetime);
      // Answered on a fresh channel, so the first is draining by now, its held stream still open.
      expect(
        yield* Effect.promise(() =>
          meshFetch(`${origin}/.well-known/t3/environment`).then((response) => response.status),
        ),
      ).toBe(200);
      expect(first.destroyed).toBe(false);
      yield* TestClock.adjust(Duration.seconds(1));
      expect(yield* Effect.promise(() => held)).toBe(200);
      // Closed once that stream ended, with no clock passing the grace.
      yield* Effect.promise(() => closing);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/**
 * A proxy to `url` that keeps each connection's upgrade request and can hold back what the
 * responder sends: held bytes are delivered, in order, when the hold is lifted.
 */
const holdingTap = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<{
          readonly url: string;
          /** Each connection's first bytes from the initiator: its upgrade request. */
          readonly upgrades: Array<string>;
          readonly clients: Array<NodeNet.Socket>;
          readonly hold: (on: boolean) => void;
          /** Settles when the responder's next bytes reach the proxy, held or not. */
          readonly nextFromResponder: () => Promise<void>;
          /** The next connection gets `response` from the proxy itself, once it has sent its upgrade. */
          readonly answerNext: (response: string) => void;
          /** Stops listening, so connections are refused, until `listen` runs; open ones stay. */
          readonly pause: () => void;
          readonly listen: () => Promise<void>;
          readonly server: NodeNet.Server;
          readonly sockets: Set<NodeNet.Socket>;
        }>((resolve) => {
          const target = new URL(url);
          const upgrades: Array<string> = [];
          const clients: Array<NodeNet.Socket> = [];
          const sockets = new Set<NodeNet.Socket>();
          const held: Array<() => void> = [];
          const waiters: Array<() => void> = [];
          let holding = false;
          const answers: Array<string> = [];
          let port = 0;
          const server = NodeNet.createServer((client) => {
            const answer = answers.shift();
            if (answer !== undefined) {
              client.on("error", () => {});
              client.once("data", (chunk: Buffer) => {
                upgrades.push(chunk.toString("latin1"));
                client.end(answer);
              });
              return;
            }
            clients.push(client);
            const upstream = NodeNet.connect(Number(target.port), target.hostname);
            let first = true;
            for (const socket of [client, upstream]) {
              sockets.add(socket);
              socket.on("error", () => {});
              socket.on("close", () => {
                client.destroy();
                upstream.destroy();
              });
            }
            client.on("data", (chunk: Buffer) => {
              if (first) upgrades.push(chunk.toString("latin1"));
              first = false;
              upstream.write(chunk);
            });
            upstream.on("data", (chunk: Buffer) => {
              const deliver = () => client.write(chunk);
              if (holding) held.push(deliver);
              else deliver();
              for (const settle of waiters.splice(0)) settle();
            });
          });
          server.listen(0, "127.0.0.1", () => {
            const address = server.address();
            port = typeof address === "object" && address !== null ? address.port : 0;
            resolve({
              url: `http://127.0.0.1:${port}/`,
              upgrades,
              clients,
              hold: (on) => {
                holding = on;
                if (!on) for (const deliver of held.splice(0)) deliver();
              },
              nextFromResponder: () => new Promise<void>((settle) => waiters.push(settle)),
              answerNext: (response) => answers.push(response),
              // Accepting stops at once; the callback, which waits for open connections, is not needed.
              pause: () => void server.close(),
              listen: () => new Promise<void>((settle) => server.listen(port, "127.0.0.1", settle)),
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

/** A machine whose channels end only by their lifetime, through a holding proxy. */
const drainingMachine = Effect.gen(function* () {
  const identity = generateMeshIdentityKeyPair();
  const anonymous = MeshChannelLimits.defaultValue().anonymous;
  const b = yield* serveMachine({
    descriptor: withIdentity(box, identity),
    proof: identity,
    channel: certified(identity, box.environmentId),
    // No keepalive, so the test clock's jumps replay no PINGs, but resumption, so a ticket can be
    // earned; the idle limit out of the way.
    limits: {
      anonymous: { ...anonymous, idleLimit: Duration.days(1) },
      features: MESH_FEATURE_RESUME,
    },
  });
  const tap = yield* holdingTap(b.url);
  const a = yield* linking;
  const entry = yield* entryFor(box, identity, tap.url);
  yield* a.channels.setRoutes(() => [entry]);
  const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
  const origin = meshOriginFor(entry.fingerprint);
  const get = (path = "/.well-known/t3/environment") =>
    meshFetch(`${origin}${path}`).then(
      (response) => response.status,
      () => 0,
    );
  return { b, tap, a, entry, meshFetch, origin, get, anonymous };
});

it.effect(
  "a request that crosses the drain notice is refused there and answered on a new channel",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const m = yield* drainingMachine;
        expect(yield* Effect.promise(() => m.get())).toBe(200);
        const [first] = m.tap.clients;
        if (first === undefined) return yield* Effect.die("no connection");
        const closing = new Promise<void>((resolve) => first.once("close", () => resolve()));
        // The responder drains, its notice held before it reaches this side.
        m.tap.hold(true);
        const notice = m.tap.nextFromResponder();
        yield* TestClock.adjust(m.anonymous.lifetime);
        yield* Effect.promise(() => notice);
        // This side has not read the notice, so the request goes on the draining channel.
        const refusal = m.tap.nextFromResponder();
        const answered = m.get();
        yield* Effect.promise(() => refusal);
        m.tap.hold(false);
        expect(yield* Effect.promise(() => answered)).toBe(200);
        expect(m.tap.clients).toHaveLength(2);
        yield* Effect.promise(() => closing);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a request sent after the drain notice goes straight to a new channel", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* drainingMachine;
      expect(yield* Effect.promise(() => m.get())).toBe(200);
      const [first] = m.tap.clients;
      if (first === undefined) return yield* Effect.die("no connection");
      const closing = new Promise<void>((resolve) => first.once("close", () => resolve()));
      const notice = m.tap.nextFromResponder();
      yield* TestClock.adjust(m.anonymous.lifetime);
      yield* Effect.promise(() => notice);
      // The empty drained channel is closed by this side, so nothing new is sent on it.
      yield* Effect.promise(() => closing);
      expect(yield* Effect.promise(() => m.get())).toBe(200);
      expect(m.tap.clients).toHaveLength(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("more requests at once than a channel's stream cap all go on that one channel", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* drainingMachine;
      const count = MESH_MAX_STREAMS + 8;
      const ids = Array.from({ length: count }, (_, index) => `burst-${index}`);
      const entered = ids.map((id) => holdEntered(id));
      const answers = Promise.all(ids.map((id) => m.get(`/test/hold?ms=1000&id=${id}`)));
      // The first streams the cap allows are in, and the rest wait for one to end.
      yield* Effect.promise(() => Promise.all(entered.slice(0, MESH_MAX_STREAMS)));
      yield* TestClock.adjust(Duration.seconds(1));
      yield* Effect.promise(() => Promise.all(entered.slice(MESH_MAX_STREAMS)));
      yield* TestClock.adjust(Duration.seconds(1));
      expect(new Set(yield* Effect.promise(() => answers))).toEqual(new Set([200]));
      expect(m.tap.clients).toHaveLength(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a request whose stream is reset after it was read is never sent again", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* drainingMachine;
      expect(yield* Effect.promise(() => m.get("/test/cut?id=replay"))).toBe(0);
      expect(cutCount("replay")).toBe(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/**
 * A linked machine, through a holding proxy, that has earned a ticket on a channel which then
 * dropped. `limits` are both pools' caps; `early` reads which upgrades carried an early message.
 */
const earnedThroughTap = (cap: { readonly maxOpen: number; readonly maxPerSource: number }) =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const defaults = MeshChannelLimits.defaultValue();
    const b = yield* serveMachine({
      descriptor: withIdentity(box, identity),
      proof: identity,
      channel: certified(identity, box.environmentId),
      limits: {
        anonymous: { ...defaults.anonymous, ...cap },
        authenticated: { ...defaults.authenticated, ...cap },
      },
    });
    const tap = yield* holdingTap(b.url);
    const a = yield* linking;
    const entry = yield* entryFor(box, identity, tap.url);
    yield* a.channels.setRoutes(() => [{ ...entry, urls: [tap.url] }]);
    const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
    const session = yield* b.auth.issueMcpClientSession({
      label: "T3 Code · Laptop",
      access: "read-only",
      peerLink: true,
      client: { deviceType: "bot" },
    });
    const authenticated = () =>
      meshFetch(`${meshOriginFor(entry.fingerprint)}/test/authenticated`, {
        headers: { authorization: `Bearer ${session.token}` },
      }).then(
        (response) => response.status,
        () => 0,
      );
    expect(yield* Effect.promise(authenticated)).toBe(200);
    // The ticket notice has crossed once a second request on the channel is answered.
    expect(yield* Effect.promise(authenticated)).toBe(200);
    const dropped = [...tap.sockets];
    for (const socket of dropped) socket.destroy();
    yield* Effect.promise(() =>
      Promise.all(
        dropped.map(
          (socket) => new Promise<void>((resolve) => socket.once("close", () => resolve())),
        ),
      ),
    );
    const early = () =>
      tap.upgrades.map(
        (upgrade) =>
          meshEarlyFirstMessage(/t3-mesh-ticket: ([A-Za-z0-9_-]+)/iu.exec(upgrade)?.[1]) !==
          undefined,
      );
    return {
      b,
      identity,
      tap,
      authenticated,
      early,
      bearer: `authorization: Bearer ${session.token}\r\n`,
    };
  });

it.effect("a ticket whose upgrade was answered 503 is offered again on the next", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* earnedThroughTap({ maxOpen: 1, maxPerSource: 1 });
      // Both pools full: a credentialed channel holds the authenticated slot, a squatter the other.
      const holder = yield* rawChannel(m.b.url, m.identity, box.environmentId);
      if (holder.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(
        holder.channel,
        `GET /test/authenticated HTTP/1.1\r\nHost: x\r\n${m.bearer}\r\n`,
      );
      expect((yield* rawChannel(m.b.url, m.identity, box.environmentId)).channel).toBeDefined();
      expect(yield* Effect.promise(m.authenticated)).toBe(0);
      // The holder goes; the ticket both sides kept on the 503 buys its slot.
      holder.socket.destroy();
      yield* Effect.promise(() => holder.closed);
      expect(yield* Effect.promise(m.authenticated)).toBe(200);
      const early = m.early();
      // Earned on the first; every upgrade after it, the refused one included, carries it.
      expect(early[0]).toBe(false);
      expect(early.length).toBeGreaterThanOrEqual(3);
      expect(early.slice(1).every(Boolean)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a ticket whose upgrade never went out is offered on the next", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* earnedThroughTap({ maxOpen: 4, maxPerSource: 4 });
      // The route is down: each connection is refused before anything is sent. The first request
      // may instead fail on the dropped channel, if this side has not yet seen it close, so a
      // second one certainly dials.
      m.tap.pause();
      expect(yield* Effect.promise(m.authenticated)).toBe(0);
      expect(yield* Effect.promise(m.authenticated)).toBe(0);
      yield* Effect.promise(m.tap.listen);
      expect(yield* Effect.promise(m.authenticated)).toBe(200);
      // Earned on the first; the refused connection sent nothing; the next carries the ticket.
      expect(m.early()).toEqual([false, true]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/**
 * An https route to `url`: TLS ends here with the localhost fixture certificate, trusted for the
 * scope, and the plaintext goes on to `url`. While `breaking`, a connection is accepted and then
 * closed before TLS completes, so the client's TCP connect succeeds and its TLS handshake fails.
 */
const tlsTap = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(async () => {
      const target = new URL(url);
      const certificate = NodeFS.readFileSync(
        new URL("../peer/fixtures/localhost-cert.pem", import.meta.url),
        "utf8",
      );
      const defaults = NodeTls.getCACertificates("default");
      NodeTls.setDefaultCACertificates([...defaults, certificate]);
      const upgrades: Array<string> = [];
      const sockets = new Set<NodeNet.Socket>();
      const keep = (socket: NodeNet.Socket) => {
        sockets.add(socket);
        socket.on("error", () => {});
        socket.on("close", () => sockets.delete(socket));
      };
      const tls = NodeTls.createServer(
        {
          key: NodeFS.readFileSync(new URL("../peer/fixtures/localhost-key.pem", import.meta.url)),
          cert: certificate,
        },
        (client) => {
          const upstream = NodeNet.connect(Number(target.port), target.hostname);
          keep(client);
          keep(upstream);
          client.on("close", () => upstream.destroy());
          upstream.on("close", () => client.destroy());
          client.once("data", (chunk: Buffer) => upgrades.push(chunk.toString("latin1")));
          client.pipe(upstream);
          upstream.pipe(client);
        },
      );
      const state = { breaking: false };
      const server = NodeNet.createServer((raw) => {
        keep(raw);
        if (state.breaking) raw.destroy();
        else tls.emit("connection", raw);
      });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const address = server.address();
      const port = typeof address === "object" && address !== null ? address.port : 0;
      return { url: `https://127.0.0.1:${port}/`, upgrades, sockets, state, server, defaults };
    }),
    (tap) =>
      Effect.sync(() => {
        for (const socket of tap.sockets) socket.destroy();
        tap.server.close();
        NodeTls.setDefaultCACertificates(tap.defaults);
      }),
  );

it.effect(
  "a ticket whose https upgrade failed in TLS, before it went out, is offered on the next",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const identity = generateMeshIdentityKeyPair();
        const b = yield* serveMachine({
          descriptor: withIdentity(box, identity),
          proof: identity,
          channel: certified(identity, box.environmentId),
        });
        const tap = yield* tlsTap(b.url);
        const a = yield* linking;
        const entry = yield* entryFor(box, identity, tap.url);
        yield* a.channels.setRoutes(() => [{ ...entry, urls: [tap.url] }]);
        const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
        const session = yield* b.auth.issueMcpClientSession({
          label: "T3 Code · Laptop",
          access: "read-only",
          peerLink: true,
          client: { deviceType: "bot" },
        });
        const authenticated = () =>
          meshFetch(`${meshOriginFor(entry.fingerprint)}/test/authenticated`, {
            headers: { authorization: `Bearer ${session.token}` },
          }).then(
            (response) => response.status,
            () => 0,
          );
        expect(yield* Effect.promise(authenticated)).toBe(200);
        // The ticket notice has crossed once a second request on the channel is answered.
        expect(yield* Effect.promise(authenticated)).toBe(200);
        // TCP connects, TLS fails: the upgrade, and the early message in it, never went out. The
        // first request may fail on the dropped channel instead, so a second one certainly dials.
        tap.state.breaking = true;
        for (const socket of tap.sockets) socket.destroy();
        expect(yield* Effect.promise(authenticated)).toBe(0);
        expect(yield* Effect.promise(authenticated)).toBe(0);
        tap.state.breaking = false;
        expect(yield* Effect.promise(authenticated)).toBe(200);
        const early = tap.upgrades.map(
          (upgrade) =>
            meshEarlyFirstMessage(/t3-mesh-ticket: ([A-Za-z0-9_-]+)/iu.exec(upgrade)?.[1]) !==
            undefined,
        );
        expect(early).toEqual([false, true]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a ticket whose upgrade was answered any other way is never offered again", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* earnedThroughTap({ maxOpen: 4, maxPerSource: 4 });
      // Something at the route reads the upgrade and refuses it, neither 503 nor a channel.
      m.tap.answerNext("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n");
      // The first request may fail on the dropped channel instead, if this side has not yet seen
      // it close; the proxy has the answered upgrade once a dial has reached it.
      while (m.tap.upgrades.length < 2) {
        expect(yield* Effect.promise(m.authenticated)).toBe(0);
      }
      expect(yield* Effect.promise(m.authenticated)).toBe(200);
      // The answered upgrade carried it; the one after carries nothing, its ticket given up.
      expect(m.early()).toEqual([false, true, false]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a ticket offered once is not offered again on the channel after", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* drainingMachine;
      const session = yield* m.b.auth.issueMcpClientSession({
        label: "T3 Code · Laptop",
        access: "read-only",
        peerLink: true,
        client: { deviceType: "bot" },
      });
      const credentialed = () =>
        m
          .meshFetch(`${m.origin}/test/authenticated`, {
            headers: { authorization: `Bearer ${session.token}` },
          })
          .then((response) => response.status);
      expect(yield* Effect.promise(credentialed)).toBe(200);
      // The ticket notice has crossed once a second request on the channel is answered.
      expect(yield* Effect.promise(credentialed)).toBe(200);
      const drop = (index: number) =>
        Effect.promise(() => {
          const client = m.tap.clients[index];
          if (client === undefined) return Promise.reject(new Error("no connection"));
          const closed = new Promise<void>((resolve) => client.once("close", () => resolve()));
          client.destroy();
          return closed;
        });
      // This side learns of a drop when its own socket closes, which can be after the proxy's: a
      // request sent before then fails on the dead channel without dialling, so it is sent again.
      const answered = Effect.gen(function* () {
        for (let attempt = 0; attempt < 3; attempt += 1) {
          if ((yield* Effect.promise(() => m.get())) === 200) return true;
        }
        return false;
      });
      yield* drop(0);
      expect(yield* answered).toBe(true);
      yield* drop(1);
      expect(yield* answered).toBe(true);
      // Only the second resumes, its field an early first message: never the ticket itself.
      const fields = m.tap.upgrades.map(
        (upgrade) => /t3-mesh-ticket: ([A-Za-z0-9_-]+)/iu.exec(upgrade)?.[1],
      );
      expect(fields.map((field) => field !== undefined)).toEqual([false, true, false]);
      expect(meshEarlyFirstMessage(fields[1])).toBeDefined();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a stream the responder opens with any kind but control carries no notice", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const key = yield* certified(identity, box.environmentId);
      const certificate = yield* key.certificateRecord;
      // A responder of its own, as another build could be: it opens an http stream saying "drain",
      // then a control stream, and reports whether the channel was still open for the second.
      const outcome = Promise.withResolvers<"open" | "closed">();
      const server = NodeNet.createServer((socket) => {
        socket.on("error", () => {});
        socket.once("close", () => outcome.resolve("closed"));
        const split = createMeshRecordReader();
        let upgraded = false;
        let buffered = Buffer.alloc(0);
        let channel: MeshChannel | undefined;
        socket.on("data", (chunk: Buffer) => {
          if (!upgraded) {
            buffered = Buffer.concat([buffered, chunk]);
            const end = buffered.indexOf("\r\n\r\n");
            if (end === -1) return;
            upgraded = true;
            socket.write(
              "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: t3-mesh\r\n\r\n",
            );
            socket.write(certificate);
            chunk = buffered.subarray(end + 4);
          }
          for (const record of split.push(chunk)) {
            if (channel !== undefined) {
              channel.receive(record);
              continue;
            }
            const accepted = acceptMeshInitiator({
              staticKey: key.staticKey,
              first: record,
              features: 0,
              crypto: nodeMeshCrypto,
            });
            socket.write(accepted.reply);
            const responder = createMeshChannel({
              transport: accepted.transport,
              features: accepted.features,
              role: "responder",
              write: (framed) => socket.write(framed),
              onClose: () => socket.destroy(),
            });
            channel = responder;
            const quiet = { data: () => {}, end: () => {}, credit: () => {} };
            responder.open("http", new TextEncoder().encode("drain"), {
              ...quiet,
              reset: () => {
                responder.open("control", new TextEncoder().encode("noop"), {
                  ...quiet,
                  reset: () => outcome.resolve("open"),
                });
              },
            });
          }
        });
      });
      yield* Effect.acquireRelease(
        Effect.promise(
          () => new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve)),
        ),
        () => Effect.sync(() => server.close()),
      );
      const address = server.address();
      const port = typeof address === "object" && address !== null ? address.port : 0;
      const a = yield* linking;
      const entry = yield* entryFor(box, identity, `http://127.0.0.1:${port}/`);
      yield* a.channels.setRoutes(() => [entry]);
      yield* a.channels.open(entry.fingerprint, "Box");
      expect(yield* Effect.promise(() => outcome.promise)).toBe("open");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a request waiting for a stream settles when its channel closes under it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* drainingMachine;
      const ids = Array.from({ length: MESH_MAX_STREAMS }, (_, index) => `full-${index}`);
      const entered = ids.map((id) => holdEntered(id));
      const held = ids.map((id) => m.get(`/test/hold?ms=600000&id=${id}`));
      yield* Effect.promise(() => Promise.all(entered));
      // Every stream is taken, so this one waits on the channel.
      const waiting = m.get();
      const [client] = m.tap.clients;
      if (client === undefined) return yield* Effect.die("no connection");
      client.destroy();
      // Both settle: the held ones fail with the channel, the waiting one is never left hanging.
      yield* Effect.promise(() => Promise.all([...held, waiting]));
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/**
 * Starts `request` with a signal, aborts it once it is waiting, and settles with the error's name,
 * or "answered": a plain fetch caller's abort, outside any Effect. On a cached channel only
 * microtasks lie before the wait, so it is waiting once a few macrotasks have run.
 */
const abortedWhileWaiting = async (request: (signal: AbortSignal) => Promise<Response>) => {
  const controller = new AbortController();
  const settled = request(controller.signal).then(
    () => "answered",
    (error: unknown) => (error instanceof Error ? error.name : "rejected"),
  );
  for (let turn = 0; turn < 3; turn += 1) {
    await new Promise<void>((resolve) => NodeTimers.setImmediate(resolve));
  }
  controller.abort();
  return settled;
};

it.effect("a request waiting for a stream gives up the moment it is aborted", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* drainingMachine;
      const ids = Array.from({ length: MESH_MAX_STREAMS }, (_, index) => `abort-${index}`);
      const entered = ids.map((id) => holdEntered(id));
      for (const id of ids) void m.get(`/test/hold?ms=600000&id=${id}`);
      yield* Effect.promise(() => Promise.all(entered));
      // Every stream is taken, so this one waits; aborting it ends it there, with no stream freed.
      const outcome = yield* Effect.promise(() =>
        abortedWhileWaiting((signal) =>
          m.meshFetch(`${m.origin}/.well-known/t3/environment`, { signal }),
        ),
      );
      expect(outcome).toBe("AbortError");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a request waiting for a stream on a channel that drains is sent on a fresh one", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const m = yield* drainingMachine;
      // Every stream is held past the lifetime and its grace, so none ends to free a slot.
      const holdMs = Duration.toMillis(
        Duration.sum(
          Duration.sum(m.anonymous.lifetime, m.anonymous.drainGrace),
          Duration.minutes(1),
        ),
      );
      const ids = Array.from({ length: MESH_MAX_STREAMS }, (_, index) => `drained-${index}`);
      const entered = ids.map((id) => holdEntered(id));
      for (const id of ids) void m.get(`/test/hold?ms=${holdMs}&id=${id}`);
      yield* Effect.promise(() => Promise.all(entered));
      const waiting = m.get();
      const notice = m.tap.nextFromResponder();
      yield* TestClock.adjust(m.anonymous.lifetime);
      yield* Effect.promise(() => notice);
      expect(yield* Effect.promise(() => waiting)).toBe(200);
      expect(m.tap.clients).toHaveLength(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
