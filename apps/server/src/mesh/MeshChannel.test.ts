// @effect-diagnostics nodeBuiltinImport:off - A tap sees what the network sees.
import * as NodeNet from "node:net";

import { NodeHttpServer } from "@effect/platform-node";
import { createMeshRecordReader } from "@t3tools/shared/mesh/channel";
import {
  generateMeshIdentityKeyPair,
  meshIdentityFingerprint,
  signMeshStaticKeyCertificate,
} from "@t3tools/shared/mesh/identity";
import { generateNoiseKeyPair } from "@t3tools/shared/mesh/noise";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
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
import { MeshChannelLimits } from "./MeshChannelRoute.ts";
import {
  certified,
  entryFor,
  linking as linking_,
  meshSettings,
  persistentState,
  serveMachine,
  trust,
  holdEntered,
  rawChannel,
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

it.effect("requests in flight as a channel starts to drain are all answered, then it closes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const anonymous = MeshChannelLimits.defaultValue().anonymous;
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
        // Only the lifetime ends this channel: its idle limit is out of the way, and with no
        // keepalive offered, the test clock's jump replays no PINGs that no PONG could answer.
        limits: { anonymous: { ...anonymous, idleLimit: Duration.days(1) }, features: 0 },
      });
      const tap = yield* tapTo(b.url);
      const a = yield* linking;
      const entry = yield* entryFor(box, identity, tap.url);
      yield* a.channels.setRoutes(() => [entry]);
      const meshFetch = a.channels.fetchVia(yield* FetchHttpClient.Fetch);
      const get = () =>
        meshFetch(`${meshOriginFor(entry.fingerprint)}/.well-known/t3/environment`).then(
          (response) => response.status,
          () => 0,
        );
      expect(yield* Effect.promise(get)).toBe(200);
      const [first] = tap.sockets;
      if (first === undefined) return yield* Effect.die("no connection");
      // Listening from now, so a close during the requests below is not missed.
      const closing = new Promise<void>((resolve) => first.once("close", () => resolve()));
      const firstClosed = Effect.promise(() => closing);
      // Past the lifetime: the responder drains while these are already on their way.
      yield* TestClock.adjust(anonymous.lifetime);
      const statuses = yield* Effect.promise(() => Promise.all(Array.from({ length: 5 }, get)));
      expect(statuses).toEqual([200, 200, 200, 200, 200]);
      // The drained channel closes once its last stream ends, with no clock passing its grace.
      yield* firstClosed;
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
