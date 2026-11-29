// @effect-diagnostics nodeBuiltinImport:off - Inner connections are served by a Node listener.
import * as NodeHttp from "node:http";

import { NodeHttpServer } from "@effect/platform-node";
import {
  acceptMeshInitiator,
  createMeshChannel,
  MESH_SUPPORTED_FEATURES,
  type MeshChannel,
  meshRecord,
  startMeshInitiator,
} from "@t3tools/shared/mesh/channel";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";
import { encodeMeshFrame } from "@t3tools/shared/mesh/mux";
import { expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import {
  certified,
  holdEntered,
  meshSettings,
  rawChannel,
  requestOver,
  serveMachine,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import { makeChannelAdmissions, makeTickets, MeshChannelLimits } from "./MeshChannelRoute.ts";
import { MeshStreamSocket } from "./MeshStreamSocket.ts";

const box = descriptorOf("environment-box", "Box");
const DEFAULTS = MeshChannelLimits.defaultValue();
// The bounds a deployment relies on, stated apart from the defaults so a looser default fails.
const HANDSHAKE_BOUND = Duration.seconds(15);
// An anonymous channel: idle, then lifetime plus drain grace, each with a margin.
const IDLE_BOUND = Duration.seconds(35);
const LIFETIME_BOUND = Duration.minutes(3);
const BUSY_STEP = Duration.seconds(20);
// Keep-alive streams stay open while draining, so a drained channel closes by the end of its grace.
const GRACE_BOUND = Duration.seconds(35);
const PER_SOURCE_BOUND = 4;
const TOTAL_BOUND = 16;
// An authenticated channel has no lifetime, only an idle limit.
const AUTHENTICATED_IDLE_BOUND = Duration.minutes(6);
const AUTHENTICATED_PER_SOURCE_BOUND = 8;
const TICKET_LIFETIME_BOUND = Duration.hours(24);
const AUTHENTICATED_TOTAL_BOUND = 32;

const machine = (
  options: Omit<
    Parameters<typeof serveMachine<never, never>>[0],
    "descriptor" | "proof" | "channel"
  > = {},
) =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const served = yield* serveMachine({
      descriptor: withIdentity(box, identity),
      proof: identity,
      channel: certified(identity, box.environmentId),
      ...options,
    });
    return { ...served, identity };
  });

const open = (
  b: Effect.Success<ReturnType<typeof machine>>,
  options?: Parameters<typeof rawChannel>[3],
) => rawChannel(b.url, b.identity, box.environmentId, options);

it.effect("with linking off the route answers as if it did not exist", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const settings = yield* meshSettings;
      const b = yield* machine({ settings: settings.layer });
      yield* settings.setLinking(false);
      expect((yield* open(b)).status).toContain(" 404 ");
      // Not even the protocol it would upgrade to shows.
      expect((yield* open(b, { upgrade: false })).status).toContain(" 404 ");
      yield* settings.setLinking(true);
      expect((yield* open(b, { upgrade: false })).status).toContain(" 426 ");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("turning linking off closes the channels already open", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const settings = yield* meshSettings;
      const b = yield* machine({ settings: settings.layer });
      const held = yield* open(b);
      expect(held.channel).toBeDefined();
      yield* settings.setLinking(false);
      yield* Effect.promise(() => held.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("one source holds at most its share of channels", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      for (let index = 0; index < PER_SOURCE_BOUND; index += 1) {
        expect((yield* open(b)).channel).toBeDefined();
      }
      expect((yield* open(b)).status).toContain(" 503 ");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it("admits channels within the total and per-source caps, counting an IPv6 /64 as one source", () => {
  const admissions = makeChannelAdmissions(DEFAULTS.anonymous);
  const sources = TOTAL_BOUND / PER_SOURCE_BOUND;
  const releases = Array.from({ length: sources }, (_, host) =>
    Array.from({ length: PER_SOURCE_BOUND }, () => admissions.acquire(`192.168.1.${host + 1}`)),
  ).flat();
  expect(releases.every((release) => release !== undefined)).toBe(true);
  expect(admissions.acquire("192.168.1.200")).toBeUndefined();
  releases[0]?.();
  expect(admissions.acquire("192.168.1.200")).toBeDefined();

  const v6 = makeChannelAdmissions(DEFAULTS.anonymous);
  for (let index = 0; index < PER_SOURCE_BOUND; index += 1) {
    expect(v6.acquire(`2001:db8:1:2::${index + 1}`)).toBeDefined();
  }
  expect(v6.acquire("2001:db8:1:2:ffff:ffff:ffff:ffff")).toBeUndefined();
  expect(v6.acquire("2001:db8:1:3::1")).toBeDefined();
});

it.effect("an initiator that never sends its handshake message is dropped at the deadline", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const stalled = yield* open(b, { handshake: false });
      yield* TestClock.adjust(HANDSHAKE_BOUND);
      yield* Effect.promise(() => stalled.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("an idle channel closes even with a stream open, and its slot is free again", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const held = [];
      for (let index = 0; index < PER_SOURCE_BOUND; index += 1) {
        const raw = yield* open(b);
        // A request that never ends its head, so the server keeps the stream open.
        raw.channel?.open("http", new Uint8Array(0), {
          data: () => {},
          end: () => {},
          reset: () => {},
          credit: () => {},
        });
        held.push(raw);
      }
      expect((yield* open(b)).status).toContain(" 503 ");
      yield* TestClock.adjust(IDLE_BOUND);
      for (const raw of held) yield* Effect.promise(() => raw.closed);
      expect((yield* open(b)).channel).toBeDefined();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a busy channel still closes at the end of its lifetime", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const raw = yield* open(b);
      const channel = raw.channel;
      if (channel === undefined) return yield* Effect.die("no channel");
      const step = BUSY_STEP;
      const steps = Math.ceil(Duration.toMillis(LIFETIME_BOUND) / Duration.toMillis(step));
      for (let index = 0; index < steps; index += 1) {
        // Each request is activity, so the idle limit never ends the channel.
        if (raw.socket.destroyed || channel.closed) break;
        // The lifetime can end the channel mid-request, which resets the stream: that is the
        // outcome under test, so a reset or a close ends the loop rather than failing it.
        const answered = yield* requestOver(
          channel,
          "GET /.well-known/t3/environment HTTP/1.1\r\nHost: x\r\n\r\n",
        ).pipe(
          Effect.as(true),
          Effect.catchDefect(() => Effect.succeed(false)),
          Effect.raceFirst(Effect.promise(() => raw.closed).pipe(Effect.as(false))),
        );
        if (!answered) break;
        yield* TestClock.adjust(step);
      }
      yield* TestClock.adjust(GRACE_BOUND);
      yield* Effect.promise(() => raw.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("an initiator that stops reading cannot make the machine queue its replies", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({ limits: { maxQueuedBytes: 64 * 1024 } });
      const raw = yield* open(b);
      const transport = raw.transport;
      if (transport === undefined) return yield* Effect.die("no channel");
      raw.socket.pause();
      // Each refused stream is answered with a reset this side never reads: far more replies than
      // the loopback socket buffers hold, so the rest would have to wait in the machine's queue.
      for (let streamId = 1; streamId < 400_000; streamId += 2) {
        raw.socket.write(
          meshRecord(
            transport.encrypt(
              encodeMeshFrame({ type: "open", streamId, kind: "control", head: new Uint8Array(0) }),
            ),
          ),
        );
      }
      yield* Effect.promise(() => raw.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a request inside the channel is seen from the outer connection's client, whatever it says",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* machine();
        // The outer peer is loopback, as a local reverse proxy is, and it names the real client.
        const raw = yield* open(b, { headers: "X-Forwarded-For: 203.0.113.9\r\n" });
        const channel = raw.channel;
        if (channel === undefined) return yield* Effect.die("no channel");
        const seen = (request: string) =>
          requestOver(channel, request).pipe(
            Effect.map((response) => JSON.parse(response.slice(response.indexOf("\r\n\r\n") + 4))),
          );
        expect(yield* seen("GET /test/client HTTP/1.1\r\nHost: localhost\r\n\r\n")).toEqual({
          direct: false,
          ip: "203.0.113.9",
        });
        expect(
          yield* seen(
            "GET /test/client HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 198.51.100.1\r\n\r\n",
          ),
        ).toEqual({ direct: false, ip: "203.0.113.9" });

        // Straight from loopback, a request inside still came from another machine's channel.
        const local = yield* open(b);
        const localChannel = local.channel;
        if (localChannel === undefined) return yield* Effect.die("no channel");
        const localSeen = (request: string) =>
          requestOver(localChannel, request).pipe(
            Effect.map((response) => JSON.parse(response.slice(response.indexOf("\r\n\r\n") + 4))),
          );
        expect(yield* localSeen("GET /test/client HTTP/1.1\r\nHost: localhost\r\n\r\n")).toEqual({
          direct: false,
          ip: "127.0.0.1",
        });
        expect(
          yield* localSeen(
            "GET /test/client HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 198.51.100.1\r\n\r\n",
          ),
        ).toEqual({ direct: false, ip: "127.0.0.1" });
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** A channel pair in memory, the responder handing its streams to `server`. */
const channelPair = (server: NodeHttp.Server) =>
  Effect.gen(function* () {
    const identity = generateMeshIdentityKeyPair();
    const key = yield* MeshChannelKey.makeCertified(identity, box.environmentId);
    const started = startMeshInitiator({
      certificateRecord: (yield* key.certificateRecord).slice(2),
      identityPublicKey: identity.publicKey,
      environmentId: box.environmentId,
      nowSeconds: Math.floor((yield* Clock.currentTimeMillis) / 1000),
    });
    if (!started.ok) return yield* Effect.die(started.reason);
    const accepted = acceptMeshInitiator({
      staticKey: key.staticKey,
      first: started.first.slice(2),
      features: MESH_SUPPORTED_FEATURES,
    });
    let initiator: MeshChannel | undefined;
    const responder: MeshChannel = createMeshChannel({
      transport: accepted.transport,
      features: accepted.features,
      role: "responder",
      write: (record) => queueMicrotask(() => initiator?.receive(record.slice(2))),
      accept: (streamId) => {
        const stream = new MeshStreamSocket(responder);
        stream.attach(streamId);
        server.emit("connection", stream);
        return stream.handlers;
      },
      onClose: () => {},
    });
    const handshake = started.finish(accepted.reply.slice(2));
    initiator = createMeshChannel({
      transport: handshake.transport,
      features: handshake.features,
      role: "initiator",
      write: (record) => queueMicrotask(() => responder.receive(record.slice(2))),
      onClose: () => {},
    });
    return initiator;
  });

it.live("an idle keep-alive connection inside a channel is closed as one outside would be", () =>
  Effect.gen(function* () {
    const server = NodeHttp.createServer((_request, response) => response.end("ok"));
    server.keepAliveTimeout = 50;
    const initiator = yield* channelPair(server);
    const ended = yield* Effect.promise(
      () =>
        new Promise<boolean>((resolve) => {
          const id = initiator.open("http", new Uint8Array(0), {
            data: (data) => initiator.consume(id, data.length),
            end: () => resolve(true),
            reset: () => resolve(true),
            credit: () => {},
          });
          initiator.send(id, new TextEncoder().encode("GET / HTTP/1.1\r\nHost: x\r\n\r\n"));
        }),
    );
    expect(ended).toBe(true);
  }),
);

const GET = (path: string, headers = "") => `GET ${path} HTTP/1.1\r\nHost: x\r\n${headers}\r\n`;
const statusOf = (response: string) => Number(response.slice(9, 12));

/** A link's bearer, as a linked machine presents it inside the channel. */
const linkBearer = (b: Effect.Success<ReturnType<typeof machine>>) =>
  b.auth
    .issueMcpClientSession({
      label: "T3 Code · Laptop",
      access: "read-only",
      peerLink: true,
      client: { deviceType: "bot" },
    })
    .pipe(Effect.map((session) => `Authorization: Bearer ${session.token}\r\n`));

it.effect(
  "a stream open when an anonymous channel reaches its lifetime finishes within the grace",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        // A long idle limit, so only the lifetime and its drain are under test.
        const b = yield* machine({
          limits: { anonymous: { ...DEFAULTS.anonymous, idleLimit: Duration.hours(1) } },
        });
        const raw = yield* open(b);
        const channel = raw.channel;
        if (channel === undefined) return yield* Effect.die("no channel");
        const held = Duration.sum(DEFAULTS.anonymous.lifetime, Duration.seconds(15));
        const entered = holdEntered("drain");
        const answer = yield* requestOver(
          channel,
          GET(`/test/hold?id=drain&ms=${Duration.toMillis(held)}`),
        ).pipe(Effect.forkScoped);
        yield* Effect.promise(() => entered);
        yield* TestClock.adjust(Duration.sum(DEFAULTS.anonymous.lifetime, Duration.seconds(5)));
        // Draining: told so, and a new stream is refused.
        yield* Effect.promise(() => raw.noticed("drain"));
        const refused = yield* requestOver(channel, GET("/.well-known/t3/environment")).pipe(
          Effect.as("answered"),
          Effect.catchDefect(() => Effect.succeed("refused")),
        );
        expect(refused).toBe("refused");
        yield* TestClock.adjust(Duration.seconds(10));
        expect(statusOf(yield* Fiber.join(answer))).toBe(200);
        yield* TestClock.adjust(GRACE_BOUND);
        yield* Effect.promise(() => raw.closed);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a channel that shows a credential leaves the anonymous pool and outlives its lifetime",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* machine({
          limits: {
            anonymous: { ...DEFAULTS.anonymous, maxOpen: 2, maxPerSource: 2 },
            authenticated: { ...DEFAULTS.authenticated, maxOpen: 2, maxPerSource: 2 },
          },
        });
        const bearer = yield* linkBearer(b);
        const trusted = yield* open(b);
        const channel = trusted.channel;
        if (channel === undefined) return yield* Effect.die("no channel");
        expect(statusOf(yield* requestOver(channel, GET("/test/authenticated", bearer)))).toBe(200);
        expect(trusted.notices.some((notice) => notice.startsWith("ticket "))).toBe(true);
        // Its anonymous slot is free again: the anonymous pool holds two more.
        const flood = [yield* open(b), yield* open(b)];
        expect(flood.every((raw) => raw.channel !== undefined)).toBe(true);
        expect((yield* open(b)).status).toContain(" 503 ");
        // Past the anonymous lifetime and grace, busy all along: only the trusted channel stays.
        const steps = Math.ceil(Duration.toMillis(LIFETIME_BOUND) / Duration.toMillis(BUSY_STEP));
        for (let index = 0; index < steps; index += 1) {
          expect(statusOf(yield* requestOver(channel, GET("/test/authenticated", bearer)))).toBe(
            200,
          );
          for (const raw of flood) {
            if (raw.channel !== undefined && !raw.channel.closed && !raw.socket.destroyed) {
              yield* requestOver(raw.channel, GET("/.well-known/t3/environment")).pipe(
                Effect.raceFirst(Effect.promise(() => raw.closed)),
                Effect.catchDefect(() => Effect.void),
              );
            }
          }
          yield* TestClock.adjust(BUSY_STEP);
        }
        for (const raw of flood) yield* Effect.promise(() => raw.closed);
        expect(trusted.socket.destroyed).toBe(false);
        expect(statusOf(yield* requestOver(channel, GET("/test/authenticated", bearer)))).toBe(200);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("an authenticated channel still closes when idle", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const bearer = yield* linkBearer(b);
      const trusted = yield* open(b);
      const channel = trusted.channel;
      if (channel === undefined) return yield* Effect.die("no channel");
      expect(statusOf(yield* requestOver(channel, GET("/test/authenticated", bearer)))).toBe(200);
      yield* TestClock.adjust(AUTHENTICATED_IDLE_BOUND);
      yield* Effect.promise(() => trusted.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** The ticket a credentialed request on `raw` earns, once the responder has sent it. */
const ticketOf = (raw: Effect.Success<ReturnType<typeof open>>) =>
  Effect.promise(() => raw.noticed("ticket ")).pipe(
    Effect.map(() => raw.notices.find((notice) => notice.startsWith("ticket "))?.slice(7) ?? ""),
  );

it.effect("a ticket admits the next channel past a full anonymous pool, once", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        limits: { anonymous: { ...DEFAULTS.anonymous, maxOpen: 1, maxPerSource: 1 } },
      });
      const bearer = yield* linkBearer(b);
      const trusted = yield* open(b);
      if (trusted.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(trusted.channel, GET("/test/authenticated", bearer));
      const ticket = yield* ticketOf(trusted);
      expect((yield* open(b)).channel).toBeDefined();
      expect((yield* open(b)).status).toContain(" 503 ");
      const resumed = yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` });
      expect(resumed.channel).toBeDefined();
      // Spent once its handshake finished.
      expect((yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` })).status).toContain(
        " 503 ",
      );
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a channel admitted on a ticket earns no ticket until a credential shows on it", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const bearer = yield* linkBearer(b);
      const trusted = yield* open(b);
      if (trusted.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(trusted.channel, GET("/test/authenticated", bearer));
      const ticket = yield* ticketOf(trusted);
      const resumed = yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` });
      const channel = resumed.channel;
      if (channel === undefined) return yield* Effect.die("no channel");
      // Traffic with no credential: a request answered without a notice for a ticket arriving.
      yield* requestOver(channel, GET("/.well-known/t3/environment"));
      expect(resumed.notices.filter((notice) => notice.startsWith("ticket "))).toEqual([]);
      // A credential now earns one, and only one, however many requests carry it.
      yield* requestOver(channel, GET("/test/authenticated", bearer));
      expect((yield* ticketOf(resumed)).length).toBeGreaterThan(0);
      yield* requestOver(channel, GET("/test/authenticated", bearer));
      yield* requestOver(channel, GET("/test/authenticated", bearer));
      expect(resumed.notices.filter((notice) => notice.startsWith("ticket "))).toHaveLength(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("one ticket, tried again and again, admits at most one channel", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        limits: { anonymous: { ...DEFAULTS.anonymous, maxOpen: 1, maxPerSource: 1 } },
      });
      const bearer = yield* linkBearer(b);
      const trusted = yield* open(b);
      if (trusted.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(trusted.channel, GET("/test/authenticated", bearer));
      const ticket = yield* ticketOf(trusted);
      // The anonymous pool is full, so only the ticket can admit.
      expect((yield* open(b)).channel).toBeDefined();
      const attempts = [];
      for (let index = 0; index < 6; index += 1) {
        attempts.push(yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` }));
      }
      expect(attempts.filter((raw) => raw.channel !== undefined)).toHaveLength(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("channels holding a pool slot on a ticket alone never keep a credentialed one out", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const cap = 2;
      const b = yield* machine({
        limits: {
          anonymous: { ...DEFAULTS.anonymous, maxOpen: cap + 1, maxPerSource: cap + 1 },
          authenticated: { ...DEFAULTS.authenticated, maxOpen: cap, maxPerSource: cap },
        },
      });
      const bearer = yield* linkBearer(b);
      // Tickets earned by credentialed channels, then spent by channels that show none.
      const holders: Array<Effect.Success<ReturnType<typeof open>>> = [];
      for (let index = 0; index < cap; index += 1) {
        const earner = yield* open(b);
        if (earner.channel === undefined) return yield* Effect.die("no channel");
        yield* requestOver(earner.channel, GET("/test/authenticated", bearer));
        const ticket = yield* ticketOf(earner);
        earner.socket.destroy();
        yield* Effect.promise(() => earner.closed);
        holders.push(yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` }));
      }
      expect(holders.every((raw) => raw.channel !== undefined)).toBe(true);
      // A linked machine's channel: its credential takes a held slot, and it earns a ticket.
      const linked = yield* open(b);
      if (linked.channel === undefined) return yield* Effect.die("no channel");
      expect(statusOf(yield* requestOver(linked.channel, GET("/test/authenticated", bearer)))).toBe(
        200,
      );
      expect((yield* ticketOf(linked)).length).toBeGreaterThan(0);
      yield* Effect.promise(() => Promise.race(holders.map((raw) => raw.closed)));
      // Past the anonymous lifetime and grace it stays, so it was promoted.
      const steps = Math.ceil(Duration.toMillis(LIFETIME_BOUND) / Duration.toMillis(BUSY_STEP));
      for (let index = 0; index < steps; index += 1) {
        expect(
          statusOf(yield* requestOver(linked.channel, GET("/test/authenticated", bearer))),
        ).toBe(200);
        yield* TestClock.adjust(BUSY_STEP);
      }
      expect(linked.socket.destroyed).toBe(false);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("a client session credential promotes a channel, as a link's does", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const session = yield* b.auth.issueSession({ label: "phone" });
      const raw = yield* open(b);
      const channel = raw.channel;
      if (channel === undefined) return yield* Effect.die("no channel");
      expect(
        statusOf(
          yield* requestOver(
            channel,
            GET("/test/session", `Authorization: Bearer ${session.token}\r\n`),
          ),
        ),
      ).toBe(200);
      expect((yield* ticketOf(raw)).length).toBeGreaterThan(0);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("the authenticated pool keeps its own per-source and total caps", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const bearer = yield* linkBearer(b);
      // A promotion's ticket goes out before the answer to the request that earned it, so once the
      // answer is in, a channel that has no ticket was not promoted.
      const promoted = (raw: Effect.Success<ReturnType<typeof open>>) =>
        raw.channel === undefined
          ? Effect.succeed(false)
          : requestOver(raw.channel, GET("/test/authenticated", bearer)).pipe(
              Effect.map(() => raw.notices.some((notice) => notice.startsWith("ticket "))),
            );
      const opened = [];
      for (let index = 0; index < AUTHENTICATED_PER_SOURCE_BOUND; index += 1) {
        const raw = yield* open(b);
        expect(yield* promoted(raw)).toBe(true);
        opened.push(raw);
      }
      // One more from the same source stays anonymous.
      const extra = yield* open(b);
      expect(yield* promoted(extra)).toBe(false);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it("admits authenticated channels within their own total cap", () => {
  const admissions = makeChannelAdmissions(DEFAULTS.authenticated);
  const releases = Array.from(
    { length: AUTHENTICATED_TOTAL_BOUND / AUTHENTICATED_PER_SOURCE_BOUND },
    (_, host) =>
      Array.from({ length: AUTHENTICATED_PER_SOURCE_BOUND }, () =>
        admissions.acquire(`192.168.2.${host + 1}`),
      ),
  ).flat();
  expect(releases.every((release) => release !== undefined)).toBe(true);
  expect(admissions.acquire("192.168.2.200")).toBeUndefined();
});

it.effect("a ticket without a credential buys no more than an anonymous channel's life", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const bearer = yield* linkBearer(b);
      const trusted = yield* open(b);
      if (trusted.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(trusted.channel, GET("/test/authenticated", bearer));
      const ticket = trusted.notices.find((notice) => notice.startsWith("ticket "))?.slice(7);
      // As an on-path observer would: the ticket off the wire, and no credential inside.
      const stolen = yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` });
      const channel = stolen.channel;
      if (channel === undefined) return yield* Effect.die("no channel");
      const steps = Math.ceil(Duration.toMillis(LIFETIME_BOUND) / Duration.toMillis(BUSY_STEP));
      for (let index = 0; index < steps && !stolen.socket.destroyed; index += 1) {
        yield* requestOver(channel, GET("/.well-known/t3/environment")).pipe(
          Effect.raceFirst(Effect.promise(() => stolen.closed)),
          Effect.catchDefect(() => Effect.void),
        );
        yield* TestClock.adjust(BUSY_STEP);
      }
      yield* Effect.promise(() => stolen.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("turning linking off during a handshake closes the channel once it finishes", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const settings = yield* meshSettings;
      const b = yield* machine({ settings: settings.layer });
      const stalled = yield* open(b, { handshake: false });
      yield* settings.setLinking(false);
      yield* Effect.promise(() => stalled.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it("a ticket stands for its lifetime and no longer, and a spent one admits nothing", () => {
  let now = 0;
  const tickets = makeTickets(DEFAULTS.ticketLifetime, () => now);
  const ticket = tickets.issue();
  now = Duration.toMillis(TICKET_LIFETIME_BOUND) - 1;
  expect(tickets.valid(ticket)).toBe(true);
  now = Duration.toMillis(TICKET_LIFETIME_BOUND);
  expect(tickets.valid(ticket)).toBe(false);
  const fresh = tickets.issue();
  tickets.spend(fresh);
  expect(tickets.valid(fresh)).toBe(false);
  expect(tickets.valid("not issued")).toBe(false);
});

it.effect("a ticket offered while the authenticated pool is full is not spent", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        limits: { authenticated: { ...DEFAULTS.authenticated, maxOpen: 1, maxPerSource: 1 } },
      });
      const bearer = yield* linkBearer(b);
      const earner = yield* open(b);
      if (earner.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(earner.channel, GET("/test/authenticated", bearer));
      const ticket = yield* ticketOf(earner);
      // The pool's only slot is the earner's, so this one comes in anonymous, ticket unspent.
      const early = yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` });
      expect(early.channel).toBeDefined();
      earner.socket.destroy();
      yield* Effect.promise(() => earner.closed);
      early.socket.destroy();
      yield* Effect.promise(() => early.closed);
      // With room again, the same ticket still admits, past a full anonymous pool.
      const blockers = [];
      for (let index = 0; index < DEFAULTS.anonymous.maxPerSource; index += 1) {
        blockers.push(yield* open(b));
      }
      expect((yield* open(b)).status).toContain(" 503 ");
      expect((yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` })).channel).toBeDefined();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
