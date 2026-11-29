// @effect-diagnostics nodeBuiltinImport:off - Inner connections are served by a Node listener.
import * as NodeHttp from "node:http";

import { NodeHttpServer } from "@effect/platform-node";
import {
  acceptMeshInitiator,
  createMeshChannel,
  decodeMeshFeatures,
  MESH_MAX_REFUSED_STREAMS,
  MESH_SUPPORTED_FEATURES,
  type MeshChannel,
  meshRecord,
} from "@t3tools/shared/mesh/channel";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";
import { createNkInitiatorWith, generateNoiseKeyPair } from "@t3tools/shared/mesh/noise";
import { encodeMeshFrame } from "@t3tools/shared/mesh/mux";
import { assert, expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";

import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import {
  ANSWER_WITHIN_MS,
  certified,
  closesWithin,
  holdEntered,
  MESH_TRANSPORTS,
  meshSettings,
  noticedWithin,
  rawChannel,
  type RawChannel,
  requestOver,
  serveMachine,
  settlesWithin,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import * as MeshChannelKey from "./MeshChannelKey.ts";
import {
  evictionFor,
  makeChannelAdmissions,
  makeTickets,
  MESH_TICKET_MAX_FAILED_ATTEMPTS,
  MeshChannelLimits,
} from "./MeshChannelRoute.ts";
import { MeshStreamSocket } from "./MeshStreamSocket.ts";

// Real time an abandoned channel's connection has to end; a polite close would wait out the WebSocket close handshake's own timeout.
const ABANDONED_CUT_MS = 20_000;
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
const STATED_TICKET_FAILED_ATTEMPTS = 3;
const LONG_LIVED_ANONYMOUS = {
  ...MeshChannelLimits.defaultValue().anonymous,
  idleLimit: Duration.days(1),
  lifetime: Duration.days(1),
};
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

type Open = (
  b: Effect.Success<ReturnType<typeof machine>>,
  options?: Parameters<typeof rawChannel>[3],
) => ReturnType<typeof rawChannel>;

/** Registers `body` once per transport, each run opening its channels with that transport. */
const both = <E>(name: string, body: (open: Open) => Effect.Effect<void, E, never>) => {
  it.effect.each(MESH_TRANSPORTS)(`${name} (%s)`, (transport) =>
    body((b, options) =>
      rawChannel(b.url, b.identity, box.environmentId, { transport, ...options }),
    ),
  );
};

both("with linking off the route answers as if it did not exist", (open) =>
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

both("turning linking off closes the channels already open", (open) =>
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

both("one source holds at most its share of channels", (open) =>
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

both("an initiator that never sends its handshake message is dropped at the deadline", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const stalled = yield* open(b, { handshake: false });
      yield* TestClock.adjust(HANDSHAKE_BOUND);
      yield* Effect.promise(() => stalled.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("an idle channel closes even with a stream open, and its slot is free again", (open) =>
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

both("a busy channel still closes at the end of its lifetime", (open) =>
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

both("an initiator that stops reading cannot make the machine queue its replies", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({ limits: { maxQueuedBytes: 64 * 1024 } });
      const raw = yield* open(b);
      const transport = raw.transport;
      if (transport === undefined) return yield* Effect.die("no channel");
      raw.socket.pause();
      // Each PING is answered with a PONG this side never reads: far more replies than the
      // loopback socket buffers hold, so the rest would have to wait in the machine's queue.
      for (let counter = 1; counter < 200_000; counter += 1) {
        const data = new Uint8Array(8);
        new DataView(data.buffer).setUint32(4, counter);
        raw.send(
          meshRecord(transport.encrypt(encodeMeshFrame({ type: "ping", streamId: 0, data }))),
        );
      }
      // Cut, not closed politely: a close frame queued behind unread replies would never arrive.
      expect(yield* closesWithin(raw, ABANDONED_CUT_MS)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both(
  "a request inside the channel is seen from the outer connection's client, whatever it says",
  (open) =>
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
    // The certificate is the shared initiator's concern; this pair needs only the handshake.
    const nk = createNkInitiatorWith({
      responderStaticPublicKey: key.staticKey.publicKey,
      ephemeralPrivateKey: generateNoiseKeyPair().privateKey,
    });
    const accepted = acceptMeshInitiator({
      staticKey: key.staticKey,
      first: nk.writeFirst(),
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
    const established = nk.readSecond(accepted.reply.slice(2));
    initiator = createMeshChannel({
      transport: established.transport,
      features: decodeMeshFeatures(established.payload),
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

both(
  "a stream open when an anonymous channel reaches its lifetime finishes within the grace",
  (open) =>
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
        expect(yield* noticedWithin(raw, "drain", ANSWER_WITHIN_MS)).toBe(true);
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

both(
  "a channel that shows a credential leaves the anonymous pool and outlives its lifetime",
  (open) =>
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

both("an authenticated channel still closes when idle", (open) =>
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

/** The ticket a credentialed request on `raw` earns; the test fails if none comes within a bound of real time. */
const ticketOf = (raw: RawChannel) =>
  noticedWithin(raw, "ticket ", ANSWER_WITHIN_MS).pipe(
    Effect.map(() => {
      const ticket = raw.notices.find((notice) => notice.startsWith("ticket "))?.slice(7);
      assert.isDefined(ticket, "the responder sent no ticket within the bound");
      return ticket;
    }),
  );

both("a ticket admits the next channel past a full anonymous pool, once", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      // The two anonymous channels below spend the source's whole admission rate; a ticket is not rated.
      const b = yield* machine({
        limits: {
          anonymous: { ...DEFAULTS.anonymous, maxOpen: 1, maxPerSource: 1, admissionBurst: 2 },
        },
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

both("a channel admitted on a ticket earns no ticket until a credential shows on it", (open) =>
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

both("one ticket, tried again and again, admits at most one channel", (open) =>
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

both("channels holding a pool slot on a ticket alone never keep a credentialed one out", (open) =>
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
      // Evicted for the linked channel: a slot that cannot be taken leaves every holder open.
      const evicted = Promise.race(holders.map((raw) => raw.closed)).then(() => true);
      expect(yield* Effect.promise(() => settlesWithin(evicted, ANSWER_WITHIN_MS, false))).toBe(
        true,
      );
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

both("a client session credential promotes a channel, as a link's does", (open) =>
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

both("the authenticated pool keeps its own per-source and total caps", (open) =>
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

both("a ticket without a credential buys no more than an anonymous channel's life", (open) =>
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

both("turning linking off during a handshake closes the channel once it finishes", (open) =>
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

both("a ticket offered while the authenticated pool is full is not spent", (open) =>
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

it("claims a ticket for one attempt at a time, and a failed attempt gives it back", () => {
  const tickets = makeTickets(DEFAULTS.ticketLifetime, () => 0);
  const ticket = tickets.issue();
  expect(tickets.claim(ticket)).toBe(true);
  expect(tickets.claim(ticket)).toBe(false);
  tickets.release(ticket);
  expect(tickets.claim(ticket)).toBe(true);
  tickets.spend(ticket);
  tickets.release(ticket);
  expect(tickets.claim(ticket)).toBe(false);
  expect(tickets.claim(undefined)).toBe(false);
});

both("one ticket offered by several channels at once admits only one of them", (open) =>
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
      const headers = `t3-mesh-ticket: ${ticket}\r\n`;
      // Admitted on the ticket, its handshake held back.
      const held = yield* open(b, { headers, handshake: false });
      expect(held.status).toBeUndefined();
      const concurrent = yield* Effect.all(
        Array.from({ length: 4 }, () => open(b, { headers })),
        { concurrency: "unbounded" },
      );
      expect(concurrent.filter((raw) => raw.channel !== undefined)).toHaveLength(0);
      // The held attempt fails, so the ticket is free for the next.
      held.socket.destroy();
      yield* Effect.promise(() => held.closed);
      expect((yield* open(b, { headers })).channel).toBeDefined();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it("a credentialed channel at its own source's cap frees only that source's ticket slots", () => {
  const admissions = makeChannelAdmissions({ maxOpen: 32, maxPerSource: 1 });
  const evict = () => {};
  const other = { source: "192.168.1.2", evict };
  expect(admissions.acquire("192.168.1.1")).toBeDefined();
  expect(admissions.acquire("192.168.1.2")).toBeDefined();
  // Its own source is full: another source's ticket slot would not admit it.
  expect(evictionFor([other], undefined, "192.168.1.1", admissions)).toBeUndefined();
  const own = { source: "192.168.1.1", evict };
  expect(evictionFor([other, own], undefined, "192.168.1.1", admissions)).toBe(own);
});

it("a credentialed channel refused by the total cap may free any source's ticket slot", () => {
  const admissions = makeChannelAdmissions({ maxOpen: 1, maxPerSource: 1 });
  const other = { source: "192.168.1.2", evict: () => {} };
  expect(admissions.acquire("192.168.1.2")).toBeDefined();
  expect(evictionFor([other], undefined, "192.168.1.1", admissions)).toBe(other);
  // Never itself.
  expect(evictionFor([other], other, "192.168.1.2", admissions)).toBeUndefined();
});

/** A ticket from a credentialed channel that is then dropped, so its slot is free again. */
const earnedTicket = (open: Open, b: Effect.Success<ReturnType<typeof machine>>, bearer: string) =>
  Effect.gen(function* () {
    const earner = yield* open(b);
    if (earner.channel === undefined) return yield* Effect.die("no channel");
    yield* requestOver(earner.channel, GET("/test/authenticated", bearer));
    const ticket = yield* ticketOf(earner);
    earner.socket.destroy();
    yield* Effect.promise(() => earner.closed);
    return `t3-mesh-ticket: ${ticket}\r\n`;
  });

both("an upgrade on a ticket that stalls its handshake never keeps a linked machine out", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        limits: {
          anonymous: { ...DEFAULTS.anonymous, maxOpen: 2, maxPerSource: 2 },
          authenticated: { ...DEFAULTS.authenticated, maxOpen: 1, maxPerSource: 1 },
        },
      });
      const bearer = yield* linkBearer(b);
      const headers = yield* earnedTicket(open, b, bearer);
      // Its slot is the authenticated pool's only one, and it never sends its handshake.
      const held = yield* open(b, { headers, handshake: false });
      expect(held.status).toBeUndefined();
      const linked = yield* open(b);
      if (linked.channel === undefined) return yield* Effect.die("no channel");
      expect(statusOf(yield* requestOver(linked.channel, GET("/test/authenticated", bearer)))).toBe(
        200,
      );
      expect((yield* ticketOf(linked)).length).toBeGreaterThan(0);
      yield* Effect.promise(() => held.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a ticket whose attempts keep stalling is void after the stated number of them", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        // One anonymous slot, held throughout: no idle limit or lifetime frees it between attempts.
        limits: { anonymous: { ...LONG_LIVED_ANONYMOUS, maxOpen: 1, maxPerSource: 1 } },
      });
      const bearer = yield* linkBearer(b);
      const headers = yield* earnedTicket(open, b, bearer);
      expect((yield* open(b)).channel).toBeDefined();
      for (let attempt = 0; attempt < STATED_TICKET_FAILED_ATTEMPTS; attempt += 1) {
        const held = yield* open(b, { headers, handshake: false });
        expect(held.status).toBeUndefined();
        yield* TestClock.adjust(HANDSHAKE_BOUND);
        yield* Effect.promise(() => held.closed);
      }
      expect((yield* open(b, { headers })).status).toContain(" 503 ");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a ticket survives fewer stalled attempts than the limit, for the real machine", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        // One anonymous slot, held throughout: no idle limit or lifetime frees it between attempts.
        limits: { anonymous: { ...LONG_LIVED_ANONYMOUS, maxOpen: 1, maxPerSource: 1 } },
      });
      const bearer = yield* linkBearer(b);
      const headers = yield* earnedTicket(open, b, bearer);
      expect((yield* open(b)).channel).toBeDefined();
      for (let attempt = 0; attempt < STATED_TICKET_FAILED_ATTEMPTS - 1; attempt += 1) {
        const held = yield* open(b, { headers, handshake: false });
        yield* TestClock.adjust(HANDSHAKE_BOUND);
        yield* Effect.promise(() => held.closed);
      }
      expect((yield* open(b, { headers })).channel).toBeDefined();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("six channels redeeming one ticket at the same moment get at most one slot", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        limits: { anonymous: { ...DEFAULTS.anonymous, maxOpen: 1, maxPerSource: 1 } },
      });
      const bearer = yield* linkBearer(b);
      const headers = yield* earnedTicket(open, b, bearer);
      expect((yield* open(b)).channel).toBeDefined();
      const attempts = yield* Effect.all(
        Array.from({ length: 6 }, () => open(b, { headers })),
        { concurrency: "unbounded" },
      );
      expect(attempts.filter((raw) => raw.channel !== undefined).length).toBeLessThanOrEqual(1);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a channel on a ticket alone is told to drain at the anonymous lifetime", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const bearer = yield* linkBearer(b);
      const headers = yield* earnedTicket(open, b, bearer);
      const ticketed = yield* open(b, { headers });
      if (ticketed.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(ticketed.channel, GET("/.well-known/t3/environment"));
      yield* TestClock.adjust(DEFAULTS.anonymous.lifetime);
      expect(yield* noticedWithin(ticketed, "drain", ANSWER_WITHIN_MS)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("streams a peer opens while a channel drains are refused, however many, uncounted", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      // Only the lifetime ends this channel: its idle limit is out of the way.
      const b = yield* machine({
        limits: { anonymous: { ...DEFAULTS.anonymous, idleLimit: Duration.days(1) } },
      });
      const raw = yield* open(b);
      const channel = raw.channel;
      if (channel === undefined) return yield* Effect.die("no channel");
      const entered = holdEntered("drain-burst");
      const holdMs = Duration.toMillis(DEFAULTS.anonymous.lifetime) + 1_000;
      const held = yield* requestOver(channel, GET(`/test/hold?id=drain-burst&ms=${holdMs}`)).pipe(
        Effect.forkScoped,
      );
      yield* Effect.promise(() => entered);
      yield* TestClock.adjust(DEFAULTS.anonymous.lifetime);
      expect(yield* noticedWithin(raw, "drain", ANSWER_WITHIN_MS)).toBe(true);
      // Far more than the flood bound, all sent after the drain began, one after another.
      const codes: Array<string> = [];
      for (let index = 0; index < MESH_MAX_REFUSED_STREAMS * 4; index += 1) {
        codes.push(
          yield* Effect.promise(
            () =>
              new Promise<string>((resolve) => {
                channel.open("http", new Uint8Array(0), {
                  data: () => {},
                  end: () => resolve("ended"),
                  reset: (code) => resolve(code),
                  credit: () => {},
                });
              }),
          ),
        );
      }
      expect(new Set(codes)).toEqual(new Set(["refused"]));
      expect(raw.socket.destroyed).toBe(false);
      // The stream already open is answered inside the grace.
      yield* TestClock.adjust(Duration.seconds(1));
      expect(statusOf(yield* Fiber.join(held))).toBe(200);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a stream of any kind but http is refused", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const raw = yield* open(b);
      const channel = raw.channel;
      if (channel === undefined) return yield* Effect.die("no channel");
      const code = yield* Effect.promise(
        () =>
          new Promise<string>((resolve) => {
            channel.open("control", new Uint8Array(0), {
              data: () => {},
              end: () => resolve("ended"),
              reset: (reset) => resolve(reset),
              credit: () => {},
            });
          }),
      );
      expect(code).toBe("refused");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a channel on a ticket alone never takes another such channel's slot", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        limits: {
          anonymous: { ...DEFAULTS.anonymous, maxOpen: 1, maxPerSource: 1 },
          authenticated: { ...DEFAULTS.authenticated, maxOpen: 1, maxPerSource: 1 },
        },
      });
      const bearer = yield* linkBearer(b);
      const first = yield* earnedTicket(open, b, bearer);
      const second = yield* earnedTicket(open, b, bearer);
      const holder = yield* open(b, { headers: first });
      expect(holder.channel).toBeDefined();
      expect((yield* open(b)).channel).toBeDefined();
      expect((yield* open(b, { headers: second })).status).toContain(" 503 ");
      expect(holder.socket.destroyed).toBe(false);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a ticket channel a credential has promoted is no longer anyone's to take", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        limits: { authenticated: { ...DEFAULTS.authenticated, maxOpen: 1, maxPerSource: 1 } },
      });
      const bearer = yield* linkBearer(b);
      const headers = yield* earnedTicket(open, b, bearer);
      const promoted = yield* open(b, { headers });
      if (promoted.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(promoted.channel, GET("/test/authenticated", bearer));
      yield* ticketOf(promoted);
      const other = yield* open(b);
      if (other.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(other.channel, GET("/test/authenticated", bearer));
      // The answer is in, so a promotion would have sent its ticket first.
      expect(other.notices.filter((notice) => notice.startsWith("ticket "))).toEqual([]);
      expect(promoted.socket.destroyed).toBe(false);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both(
  "a channel that first found the authenticated pool full is promoted once it has room",
  (open) =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* machine({
          limits: { authenticated: { ...DEFAULTS.authenticated, maxOpen: 1, maxPerSource: 1 } },
        });
        const bearer = yield* linkBearer(b);
        const holder = yield* open(b);
        if (holder.channel === undefined) return yield* Effect.die("no channel");
        yield* requestOver(holder.channel, GET("/test/authenticated", bearer));
        yield* ticketOf(holder);
        const waiting = yield* open(b);
        if (waiting.channel === undefined) return yield* Effect.die("no channel");
        yield* requestOver(waiting.channel, GET("/test/authenticated", bearer));
        expect(waiting.notices.filter((notice) => notice.startsWith("ticket "))).toEqual([]);
        // Ended rather than destroyed, so it closes only once the responder has closed its side, which it does after freeing the holder's slot: the next credentialed request finds room.
        holder.socket.end();
        yield* Effect.promise(() => holder.closed);
        yield* requestOver(waiting.channel, GET("/test/authenticated", bearer));
        yield* ticketOf(waiting);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it("states how many stalled attempts void a ticket", () => {
  expect(MESH_TICKET_MAX_FAILED_ATTEMPTS).toBe(STATED_TICKET_FAILED_ATTEMPTS);
});

both("a ticket spent on a finished handshake admits nothing once that channel has gone", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        limits: { anonymous: { ...LONG_LIVED_ANONYMOUS, maxOpen: 1, maxPerSource: 1 } },
      });
      const bearer = yield* linkBearer(b);
      const headers = yield* earnedTicket(open, b, bearer);
      expect((yield* open(b)).channel).toBeDefined();
      const used = yield* open(b, { headers });
      expect(used.channel).toBeDefined();
      used.socket.destroy();
      yield* Effect.promise(() => used.closed);
      expect((yield* open(b, { headers })).status).toContain(" 503 ");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

// A wall clock taken back by an hour (an NTP correction, a resumed machine), as `setTime` to an
// earlier time does: the test clock's monotonic time does not move back with it.
const WALL_STEP_BACK = Duration.hours(1);
const stepWallClockBack = Effect.gen(function* () {
  const wall = yield* Clock.currentTimeMillis;
  yield* TestClock.setTime(wall - Duration.toMillis(WALL_STEP_BACK));
});
/** A keepalive the responder answers, which is not activity but has the channel check its time. */
const ping = (raw: RawChannel) => raw.channel?.ping(Uint8Array.of(0, 0, 0, 0, 0, 0, 0, 1));

both("a wall clock taken back never stretches an anonymous channel's idle limit", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine();
      const raw = yield* open(b);
      if (raw.channel === undefined) return yield* Effect.die("no channel");
      yield* stepWallClockBack;
      // The time it was idle passes; the deadline it was given at the start is still behind it.
      yield* TestClock.adjust(IDLE_BOUND);
      ping(raw);
      yield* Effect.promise(() => raw.closed);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a wall clock taken back never stretches an anonymous channel's lifetime", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        limits: { anonymous: { ...DEFAULTS.anonymous, idleLimit: Duration.days(1) } },
      });
      const raw = yield* open(b);
      if (raw.channel === undefined) return yield* Effect.die("no channel");
      yield* stepWallClockBack;
      yield* TestClock.adjust(DEFAULTS.anonymous.lifetime);
      ping(raw);
      expect(yield* noticedWithin(raw, "drain", ANSWER_WITHIN_MS)).toBe(true);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a wall clock taken back never stretches a ticket's lifetime", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const b = yield* machine({
        limits: { anonymous: { ...LONG_LIVED_ANONYMOUS, maxOpen: 1, maxPerSource: 1 } },
      });
      const bearer = yield* linkBearer(b);
      const headers = yield* earnedTicket(open, b, bearer);
      expect((yield* open(b)).channel).toBeDefined();
      yield* stepWallClockBack;
      yield* TestClock.adjust(TICKET_LIFETIME_BOUND);
      // Past its lifetime by the time that has really passed, the ticket admits nothing.
      expect((yield* open(b, { headers })).status).toContain(" 503 ");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a refused page spends no ticket, and a full pool spends no admission", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      // Three anonymous admissions: trusted, held and the last; refusals and the ticket spend none.
      const b = yield* machine({
        limits: {
          anonymous: { ...DEFAULTS.anonymous, maxOpen: 1, maxPerSource: 1, admissionBurst: 3 },
        },
      });
      const bearer = yield* linkBearer(b);
      const trusted = yield* open(b);
      if (trusted.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(trusted.channel, GET("/test/authenticated", bearer));
      expect(yield* noticedWithin(trusted, "ticket ", ANSWER_WITHIN_MS)).toBe(true);
      const ticket = trusted.notices.find((notice) => notice.startsWith("ticket "))?.slice(7);
      // A page from another site offering the ticket is refused before the ticket is read.
      const refused = yield* open(b, {
        headers: `Origin: https://attacker.example\r\nt3-mesh-ticket: ${ticket}\r\n`,
      });
      expect(refused.status).toContain(" 403 ");
      // The anonymous pool holds one channel; a second is refused for the pool, not the rate.
      const held = yield* open(b);
      expect(held.channel).toBeDefined();
      expect((yield* open(b)).status).toContain(" 503 ");
      held.socket.destroy();
      yield* Effect.promise(() => held.closed);
      const resumed = yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` });
      expect(resumed.channel).toBeDefined();
      const anonymous = yield* open(b);
      expect(anonymous.channel).toBeDefined();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a ticket that finds the authenticated pool full takes no unrated anonymous slot", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      // One authenticated slot, and one anonymous admission, which the trusted channel spends.
      const b = yield* machine({
        limits: {
          anonymous: { ...DEFAULTS.anonymous, admissionBurst: 1 },
          authenticated: { ...DEFAULTS.authenticated, maxOpen: 1, maxPerSource: 1 },
        },
      });
      const bearer = yield* linkBearer(b);
      const trusted = yield* open(b);
      if (trusted.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(trusted.channel, GET("/test/authenticated", bearer));
      expect(yield* noticedWithin(trusted, "ticket ", ANSWER_WITHIN_MS)).toBe(true);
      const ticket = trusted.notices.find((notice) => notice.startsWith("ticket "))?.slice(7);
      // The anonymous pool has room, but this source has no admission left to spend on it.
      expect((yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` })).status).toContain(
        " 503 ",
      );
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a page presents its ticket as a subprotocol, which is redeemed once and never echoed",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* machine({
          limits: { anonymous: { ...DEFAULTS.anonymous, maxOpen: 1, maxPerSource: 1 } },
        });
        const bearer = yield* linkBearer(b);
        const trusted = yield* rawChannel(b.url, b.identity, box.environmentId, {
          transport: "websocket",
        });
        if (trusted.channel === undefined) return yield* Effect.die("no channel");
        yield* requestOver(trusted.channel, GET("/test/authenticated", bearer));
        const ticket = yield* ticketOf(trusted);
        const held = yield* rawChannel(b.url, b.identity, box.environmentId, {
          transport: "websocket",
        });
        expect(held.channel).toBeDefined();
        const page = (protocols: string) =>
          rawChannel(b.url, b.identity, box.environmentId, { transport: "websocket", protocols });
        const resumed = yield* page(`t3-mesh, t3-mesh-ticket.${ticket}`);
        expect(resumed.channel).toBeDefined();
        expect(resumed.head).not.toContain(ticket);
        // Spent once its handshake finished: the anonymous pool is still full.
        expect((yield* page(`t3-mesh, t3-mesh-ticket.${ticket}`)).status).toContain(" 503 ");
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a ticket that falls back to the anonymous pool spends an admission", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      // One authenticated slot, which the trusted channel holds, and two anonymous admissions.
      const b = yield* machine({
        limits: {
          anonymous: { ...DEFAULTS.anonymous, admissionBurst: 2 },
          authenticated: { ...DEFAULTS.authenticated, maxOpen: 1, maxPerSource: 1 },
        },
      });
      const bearer = yield* linkBearer(b);
      const trusted = yield* open(b);
      if (trusted.channel === undefined) return yield* Effect.die("no channel");
      yield* requestOver(trusted.channel, GET("/test/authenticated", bearer));
      const ticket = yield* ticketOf(trusted);
      // The authenticated pool is full, so the ticket's channel takes an anonymous slot and spends the last admission.
      const fallback = yield* open(b, { headers: `t3-mesh-ticket: ${ticket}\r\n` });
      expect(fallback.channel).toBeDefined();
      expect((yield* open(b)).status).toContain(" 503 ");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "one ticket offered at once by header and by subprotocol admits at most one channel",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* machine({
          limits: { anonymous: { ...DEFAULTS.anonymous, maxOpen: 1, maxPerSource: 1 } },
        });
        const bearer = yield* linkBearer(b);
        const headers = yield* earnedTicket(
          (target, options) => rawChannel(target.url, target.identity, box.environmentId, options),
          b,
          bearer,
        );
        const ticket = headers.slice("t3-mesh-ticket: ".length, -2);
        // The anonymous pool is full, so only the ticket's authenticated slot can admit anyone.
        expect((yield* rawChannel(b.url, b.identity, box.environmentId)).channel).toBeDefined();
        const byHeader = () =>
          rawChannel(b.url, b.identity, box.environmentId, { transport: "upgrade", headers });
        const bySubprotocol = () =>
          rawChannel(b.url, b.identity, box.environmentId, {
            transport: "websocket",
            protocols: `t3-mesh, t3-mesh-ticket.${ticket}`,
          });
        const attempts = yield* Effect.all(
          [byHeader(), bySubprotocol(), byHeader(), bySubprotocol(), byHeader(), bySubprotocol()],
          { concurrency: "unbounded" },
        );
        expect(attempts.filter((raw) => raw.channel !== undefined).length).toBeLessThanOrEqual(1);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both(
  "a ticket voided by stalled attempts is then an ordinary first contact under the rate",
  (open) =>
    Effect.scoped(
      Effect.gen(function* () {
        // One anonymous admission, which the earner spends, and a refill longer than the test's stalls.
        const refill = Duration.minutes(10);
        const b = yield* machine({
          limits: {
            anonymous: { ...LONG_LIVED_ANONYMOUS, admissionBurst: 1, admissionRefill: refill },
          },
        });
        const bearer = yield* linkBearer(b);
        const headers = yield* earnedTicket(open, b, bearer);
        for (let attempt = 0; attempt < STATED_TICKET_FAILED_ATTEMPTS; attempt += 1) {
          const held = yield* open(b, { headers, handshake: false });
          expect(held.status).toBeUndefined();
          yield* TestClock.adjust(HANDSHAKE_BOUND);
          yield* Effect.promise(() => held.closed);
        }
        // Void, so it buys no authenticated slot: an anonymous one, which this source's rate refuses.
        expect((yield* open(b, { headers })).status).toContain(" 503 ");
        yield* TestClock.adjust(refill);
        const admitted = yield* open(b, { headers });
        expect(admitted.channel).toBeDefined();
        // Admitted as a first contact, so it spent the admission it was rated for.
        expect((yield* open(b)).status).toContain(" 503 ");
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a ticket a page offers as a subprotocol is voided by stalled attempts as the header's is",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* machine({
          // One anonymous slot, held throughout: no idle limit or lifetime frees it between attempts.
          limits: { anonymous: { ...LONG_LIVED_ANONYMOUS, maxOpen: 1, maxPerSource: 1 } },
        });
        const bearer = yield* linkBearer(b);
        const headers = yield* earnedTicket(
          (target, options) => rawChannel(target.url, target.identity, box.environmentId, options),
          b,
          bearer,
        );
        const ticket = headers.slice("t3-mesh-ticket: ".length, -2);
        const page = (handshake: boolean) =>
          rawChannel(b.url, b.identity, box.environmentId, {
            transport: "websocket",
            protocols: `t3-mesh, t3-mesh-ticket.${ticket}`,
            handshake,
          });
        expect((yield* rawChannel(b.url, b.identity, box.environmentId)).channel).toBeDefined();
        for (let attempt = 0; attempt < STATED_TICKET_FAILED_ATTEMPTS; attempt += 1) {
          const held = yield* page(false);
          expect(held.status).toBeUndefined();
          yield* TestClock.adjust(HANDSHAKE_BOUND);
          yield* Effect.promise(() => held.closed);
        }
        // Void: it buys no authenticated slot, and the anonymous pool is full.
        expect((yield* page(true)).status).toContain(" 503 ");
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both("a wall clock stepped backwards never stops a source's admissions past one refill", (open) =>
  Effect.scoped(
    Effect.gen(function* () {
      const refill = DEFAULTS.anonymous.admissionRefill;
      const b = yield* machine({
        limits: { anonymous: { ...DEFAULTS.anonymous, admissionBurst: 1 } },
      });
      const first = yield* open(b);
      expect(first.channel).toBeDefined();
      first.socket.destroy();
      yield* Effect.promise(() => first.closed);
      expect((yield* open(b)).status).toContain(" 503 ");
      yield* stepWallClockBack;
      expect((yield* open(b)).status).toContain(" 503 ");
      yield* TestClock.adjust(refill);
      expect((yield* open(b)).channel).toBeDefined();
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

both(
  "the admission rate reads monotonic time, so a wall clock stepped back and returned grants nothing",
  (open) =>
    Effect.scoped(
      Effect.gen(function* () {
        // A real clock under an NTP correction: wall time steps back and returns while monotonic time runs on.
        const base = yield* Clock.Clock;
        let wallOffset = 0;
        const stepped: Clock.Clock = {
          ...base,
          currentTimeMillisUnsafe: () => base.currentTimeMillisUnsafe() + wallOffset,
        };
        yield* TestClock.setTime(2 * Duration.toMillis(WALL_STEP_BACK));
        yield* Effect.gen(function* () {
          const b = yield* machine({
            limits: { anonymous: { ...DEFAULTS.anonymous, admissionBurst: 1 } },
          });
          const first = yield* open(b);
          expect(first.channel).toBeDefined();
          first.socket.destroy();
          yield* Effect.promise(() => first.closed);
          expect((yield* open(b)).status).toContain(" 503 ");
          wallOffset = -Duration.toMillis(WALL_STEP_BACK);
          expect((yield* open(b)).status).toContain(" 503 ");
          // No time has passed, so a rate read from the wall clock would count the return as an hour of refill.
          wallOffset = 0;
          expect((yield* open(b)).status).toContain(" 503 ");
        }).pipe(Effect.provideService(Clock.Clock, stepped));
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "a WebSocket offering a ticket both ways redeems the subprotocol's and leaves the header's",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const b = yield* machine({
          limits: { anonymous: { ...LONG_LIVED_ANONYMOUS, maxOpen: 1, maxPerSource: 1 } },
        });
        const bearer = yield* linkBearer(b);
        const headers = yield* earnedTicket(
          (target, options) => rawChannel(target.url, target.identity, box.environmentId, options),
          b,
          bearer,
        );
        // The anonymous pool is full, so only a redeemed ticket admits anyone.
        expect((yield* rawChannel(b.url, b.identity, box.environmentId)).channel).toBeDefined();
        // A ticket this machine never issued as the subprotocol, the valid one as the header.
        const twoWays = yield* rawChannel(b.url, b.identity, box.environmentId, {
          transport: "websocket",
          protocols: "t3-mesh, t3-mesh-ticket.not-a-ticket",
          headers,
        });
        expect(twoWays.status).toContain(" 503 ");
        // The header's ticket was never claimed, so it still admits.
        const byHeader = yield* rawChannel(b.url, b.identity, box.environmentId, {
          transport: "websocket",
          headers,
        });
        expect(byHeader.channel).toBeDefined();
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
