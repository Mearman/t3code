// @effect-diagnostics nodeBuiltinImport:off - A raw listener stands in for a machine that stalls or quits mid-handshake.
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodeTimers from "node:timers";

import { NodeHttpServer } from "@effect/platform-node";
import {
  meshIdentityFingerprint,
  signMeshStaticKeyCertificate,
} from "@t3tools/shared/mesh/identity";
import {
  createMeshRecordReader,
  meshCertificateRecord,
  meshRecord,
} from "@t3tools/shared/mesh/channel";
import {
  generateMeshIdentityKeyPair,
  generateNoiseKeyPair,
} from "@t3tools/shared/mesh/keys.testkit";
import { createNkResponderWith } from "@t3tools/shared/mesh/noise";
import { expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";
import { MESH_CHANNEL_ROUTE } from "@t3tools/contracts";
import { vi } from "vite-plus/test";

import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import { certified, entryFor, linking, serveMachine, withIdentity } from "./MeshChannel.testkit.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import { darkeningProxy } from "./MeshProxy.testkit.ts";

// The real `request`, watched, so a test can see whether the dial gave up the requests it made.
vi.mock("node:http", { spy: true });

/** Every upgrade request the dial has made, and whether each was destroyed. */
const dialRequestsDestroyed = () =>
  vi
    .mocked(NodeHttp.request)
    .mock.results.flatMap((result) =>
      result.type === "return" && result.value.path === MESH_CHANNEL_ROUTE
        ? [result.value.destroyed]
        : [],
    );

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box");
// The dial's bound on connecting, the answer and the handshake, stated apart from the constant.
const DIAL_DEADLINE = Duration.seconds(10);

/** Lets fibers and sockets the clock just woke run, with no time passing on either clock. */
const settle = Effect.gen(function* () {
  for (let turn = 0; turn < 5; turn += 1) {
    yield* Effect.yieldNow;
    yield* Effect.promise(() => new Promise<void>((resolve) => NodeTimers.setImmediate(resolve)));
  }
});

/** A listener that answers the upgrade with a 101 and then does `then` with the socket; `closed` settles when the dialler's end goes. */
const upgradeThen = (then: (socket: NodeNet.Socket) => void) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<{
          readonly url: string;
          readonly server: NodeNet.Server;
          readonly sockets: Set<NodeNet.Socket>;
          readonly closed: Promise<void>;
        }>((resolve) => {
          let dialClosed: () => void = () => {};
          const closed = new Promise<void>((settle) => {
            dialClosed = settle;
          });
          const sockets = new Set<NodeNet.Socket>();
          const server = NodeNet.createServer((socket) => {
            sockets.add(socket);
            socket.on("error", () => {});
            socket.on("close", () => dialClosed());
            socket.once("data", () => {
              socket.write(
                "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: t3-mesh\r\n\r\n",
              );
              then(socket);
            });
          });
          server.listen(0, "127.0.0.1", () => {
            const address = server.address();
            const port = typeof address === "object" && address !== null ? address.port : 0;
            resolve({ url: `http://127.0.0.1:${port}/`, server, sockets, closed });
          });
        }),
    ),
    releaseListener,
  );

/** Ends every connection, then the listener: Node closes a server only once its connections have ended, so a connection a dialler left open would otherwise keep the release waiting. */
const releaseListener = (listener: {
  readonly server: NodeNet.Server;
  readonly sockets: Set<NodeNet.Socket>;
}) =>
  Effect.sync(() => {
    for (const socket of listener.sockets) socket.destroy();
    listener.server.close();
  });

const openAt = (url: string) =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const a = yield* linking(laptop);
    const entry = yield* entryFor(box, identity, url);
    yield* a.channels.setRoutes(() => [entry]);
    return { a, open: a.channels.open(meshIdentityFingerprint(identity.publicKey), "Box") };
  });

/** A listener that accepts the connection and never answers; `connected` settles when the dialler's connection arrives and `closed` when it goes. */
const neverAnswers = Effect.acquireRelease(
  Effect.promise(
    () =>
      new Promise<{
        readonly url: string;
        readonly server: NodeNet.Server;
        readonly sockets: Set<NodeNet.Socket>;
        readonly connected: Promise<void>;
        readonly closed: Promise<void>;
      }>((resolve) => {
        let dialConnected: () => void = () => {};
        const connected = new Promise<void>((settle) => {
          dialConnected = settle;
        });
        let dialClosed: () => void = () => {};
        const closed = new Promise<void>((settle) => {
          dialClosed = settle;
        });
        const sockets = new Set<NodeNet.Socket>();
        const server = NodeNet.createServer((socket) => {
          sockets.add(socket);
          socket.on("error", () => {});
          socket.on("close", () => dialClosed());
          // Read and drop what arrives, or the socket never reaches its end and never closes.
          socket.resume();
          dialConnected();
        });
        server.listen(0, "127.0.0.1", () => {
          const address = server.address();
          const port = typeof address === "object" && address !== null ? address.port : 0;
          resolve({ url: `http://127.0.0.1:${port}/`, server, sockets, connected, closed });
        });
      }),
  ),
  releaseListener,
);

it.effect(
  "a machine that never answers the upgrade is unreachable at the dial deadline, and is let go",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        vi.mocked(NodeHttp.request).mockClear();
        const silent = yield* neverAnswers;
        const { open } = yield* openAt(silent.url);
        const opening = yield* Effect.forkScoped(Effect.flip(open));
        yield* Effect.promise(() => silent.connected);
        yield* settle;
        yield* TestClock.adjust(DIAL_DEADLINE);
        yield* settle;
        expect(opening.pollUnsafe()).toBeDefined();
        const refused = yield* Fiber.join(opening);
        expect(refused.message).toMatch(/did not answer at any address/u);
        // The dial destroyed its request, so the machine sees the connection end.
        expect(dialRequestsDestroyed()).toEqual([true]);
        yield* Effect.promise(() => silent.closed);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a machine that stalls after the upgrade is unreachable once the dial deadline passes",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const silent = yield* upgradeThen(() => {});
        const { open } = yield* openAt(silent.url);
        const opening = yield* Effect.forkScoped(Effect.flip(open));
        yield* settle;
        yield* TestClock.adjust(Duration.subtract(DIAL_DEADLINE, Duration.millis(1)));
        yield* settle;
        expect(opening.pollUnsafe()).toBeUndefined();
        yield* TestClock.adjust(Duration.millis(1));
        yield* settle;
        // Settled by the clock alone: no real time has passed.
        expect(opening.pollUnsafe()).toBeDefined();
        const refused = yield* Fiber.join(opening);
        expect(refused.message).toMatch(/did not answer at any address/u);
        // The dialler gave the connection up rather than leaving it open with the handshake unfinished.
        yield* Effect.promise(() => silent.closed);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "the approved identity replying with no feature list is reported as offering no channel",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const identity = generateMeshIdentityKeyPair();
        const staticKey = generateNoiseKeyPair();
        const nowSeconds = Math.floor((yield* Clock.currentTimeMillis) / 1000);
        // An authentic reply from the certified key whose payload predates feature lists.
        const featureless = yield* upgradeThen((socket) => {
          socket.write(
            meshCertificateRecord(
              signMeshStaticKeyCertificate({
                identityPrivateKey: identity.privateKey,
                environmentId: box.environmentId,
                staticPublicKey: staticKey.publicKey,
                notAfter: nowSeconds + 60,
              }),
            ),
          );
          const records = createMeshRecordReader();
          socket.on("data", (chunk: Buffer) => {
            for (const record of records.push(chunk)) {
              const responder = createNkResponderWith({
                staticKey,
                ephemeralPrivateKey: generateNoiseKeyPair().privateKey,
              });
              responder.readFirst(record);
              socket.write(meshRecord(responder.writeSecond().message));
            }
          });
        });
        const a = yield* linking(laptop);
        const entry = yield* entryFor(box, identity, featureless.url);
        yield* a.channels.setRoutes(() => [entry]);
        const refused = yield* Effect.flip(
          a.channels.open(meshIdentityFingerprint(identity.publicKey), "Box"),
        );
        expect(refused).toMatchObject({ reason: "needs_encrypted_channel" });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a machine that ends the connection mid-handshake is unreachable", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const quitting = yield* upgradeThen((socket) => socket.end());
      const { open } = yield* openAt(quitting.url);
      const refused = yield* Effect.flip(open);
      expect(refused.message).toMatch(/did not answer at any address/u);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "the approved identity's own expired certificate is reported as that identity not reached",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        yield* TestClock.adjust(Duration.seconds(1_000));
        const identity = generateMeshIdentityKeyPair();
        // Signed by the approved identity, for this machine, and past its date by the dialler's clock.
        const expired = MeshChannelKey.make(generateNoiseKeyPair(), (ownKey) =>
          signMeshStaticKeyCertificate({
            identityPrivateKey: identity.privateKey,
            environmentId: box.environmentId,
            staticPublicKey: ownKey,
            notAfter: 500,
          }),
        );
        const b = yield* serveMachine({
          descriptor: withIdentity(box, identity),
          proof: identity,
          channel: expired,
        });
        const a = yield* linking(laptop);
        const entry = yield* entryFor(box, identity, b.url);
        yield* a.channels.setRoutes(() => [entry]);
        const refused = yield* Effect.flip(
          a.channels.open(meshIdentityFingerprint(identity.publicKey), "Box"),
        );
        expect(refused.message).toMatch(/did not prove the identity you approved/u);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("an open channel outlives the dial deadline and keeps serving", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const identity = generateMeshIdentityKeyPair();
      const b = yield* serveMachine({
        descriptor: withIdentity(box, identity),
        proof: identity,
        channel: certified(identity, box.environmentId),
      });
      const proxy = yield* darkeningProxy(b.url);
      const a = yield* linking(laptop);
      const entry = yield* entryFor(box, identity, proxy.url);
      yield* a.channels.setRoutes(() => [entry]);
      const fingerprint = meshIdentityFingerprint(identity.publicKey);
      yield* a.channels.open(fingerprint, "Box");
      const channel = [...proxy.sockets];
      yield* TestClock.adjust(Duration.sum(DIAL_DEADLINE, Duration.seconds(1)));
      yield* settle;
      yield* a.channels.open(fingerprint, "Box");
      // The first channel is still open; route measuring may have timed a handshake beside it.
      expect(channel.some((socket) => socket.destroyed)).toBe(false);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
