import { EnvironmentId } from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Result from "effect/Result";
import { x25519 } from "@noble/curves/ed25519";
import { vi } from "vite-plus/test";

import { generateMeshIdentityKeyPair, generateNoiseKeyPair } from "./keys.testkit.ts";
import {
  createMeshRecordReader,
  MESH_FEATURE_KEEPALIVE,
  MESH_FEATURE_RESUME,
  MESH_REPLY_BYTES,
  MESH_SUPPORTED_FEATURES,
} from "./channel.ts";
import { type MeshCrypto, nobleMeshCrypto, nobleMeshPrimitives } from "./crypto.ts";
import {
  certificateRecordFor,
  failureOf,
  initiatorHooks,
  memoryTransportPair,
  NOW,
  openInitiator,
  pinnedResponder,
  seededRandom,
  type ServedResponder,
  serveResponder,
  TEST_TICKET,
  testTicketNotice,
  ticketNotice,
} from "./initiator.testkit.ts";
import { MESH_KEEPALIVE_INTERVAL_MS, MESH_KEEPALIVE_MAX_MISSES } from "./keepalive.ts";
import {
  MESH_EARLY_FIRST_MESSAGE_BYTES,
  meshEarlyFirstMessage,
  RESUME_NOTICE,
  startMeshResumption,
} from "./resumption.ts";
import type { MeshRecordTransport } from "./transport.ts";

const encoder = new TextEncoder();
const EMPTY = new Uint8Array(0);
const silentStream = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };

describe("the initiator over an in-memory transport", () => {
  it("opens a channel with the features the responder offered", async () => {
    for (const offered of [MESH_SUPPORTED_FEATURES, 0]) {
      const pinned = pinnedResponder();
      const { a, b } = memoryTransportPair();
      serveResponder(b.transport, { ...pinned, features: offered });
      const { opening, heard } = openInitiator(a.transport, pinned.identity.publicKey);
      const channel = await opening;
      expect(channel.closed).toBe(false);
      // Keepalives are paced only when offered, at the stated interval.
      expect(heard.heard.timers.map((timer) => timer.ms)).toEqual(
        offered === 0 ? [] : [MESH_KEEPALIVE_INTERVAL_MS],
      );
    }
  });

  it("carries a stream both ways once open", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    let served: ServedResponder | undefined;
    serveResponder(b.transport, {
      ...pinned,
      features: MESH_SUPPORTED_FEATURES,
      accept: (streamId) => ({
        data: (data) => {
          served?.channel.consume(streamId, data.length);
          served?.channel.send(streamId, data);
          served?.channel.end(streamId);
        },
        end: () => {},
        reset: () => {},
        credit: () => {},
      }),
      afterHandshake: (responder) => {
        served = responder;
      },
    });
    const channel = await openInitiator(a.transport, pinned.identity.publicKey).opening;
    const echoed = await new Promise<string>((resolve) => {
      let text = "";
      const id = channel.open("http", EMPTY, {
        data: (data) => {
          text += new TextDecoder().decode(data);
          channel.consume(id, data.length);
        },
        end: () => resolve(text),
        reset: () => resolve(`reset ${text}`),
        credit: () => {},
      });
      channel.send(id, encoder.encode("hello"));
    });
    expect(echoed).toBe("hello");
  });

  it("writes nothing before the certificate verifies, then only the first message", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const served = serveResponder(b.transport, { ...pinned, features: 0 });
    await openInitiator(a.transport, pinned.identity.publicKey).opening;
    // The first write is the framed first NK message and nothing came before it.
    const [first] = a.written;
    expect(first?.length).toBe(2 + 48);
    expect(served.firsts.length).toBe(1);
  });

  it("refuses a certificate the pinned identity did not sign, and writes nothing", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, { ...pinned, features: 0 });
    const stranger = generateMeshIdentityKeyPair();
    const failure = await failureOf(openInitiator(a.transport, stranger.publicKey).opening);
    expect({ failure, written: a.written.length, resets: a.resets }).toEqual({
      failure: "identity_refused",
      written: 0,
      resets: ["violation"],
    });
  });

  it("refuses a certificate for another environment, and writes nothing", async () => {
    const identity = generateMeshIdentityKeyPair();
    const staticKey = generateNoiseKeyPair();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, {
      staticKey,
      features: 0,
      certificate: certificateRecordFor({
        identityPrivateKey: identity.privateKey,
        staticPublicKey: staticKey.publicKey,
        environmentId: EnvironmentId.make("environment-other"),
      }),
    });
    const failure = await failureOf(openInitiator(a.transport, identity.publicKey).opening);
    expect({ failure, written: a.written.length }).toEqual({
      failure: "identity_refused",
      written: 0,
    });
  });

  it("reports an expired certificate only when the pinned identity signed it", async () => {
    const pinned = pinnedResponder(NOW - 1);
    const signed = memoryTransportPair();
    serveResponder(signed.b.transport, { ...pinned, features: 0 });
    expect(
      await failureOf(openInitiator(signed.a.transport, pinned.identity.publicKey).opening),
    ).toBe("certificate_expired");
    // An impostor's stale certificate is refused as an impostor, never blamed on the clock.
    const forged = memoryTransportPair();
    serveResponder(forged.b.transport, { ...pinned, features: 0 });
    const other = generateMeshIdentityKeyPair();
    expect(await failureOf(openInitiator(forged.a.transport, other.publicKey).opening)).toBe(
      "identity_refused",
    );
  });

  it("refuses a reply from anyone but the holder of the certified static key", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    // The real certificate, replayed by a machine without its static key, which can only guess.
    serveResponder(b.transport, { ...pinned, features: 0, forgeReply: true });
    const failure = await failureOf(openInitiator(a.transport, pinned.identity.publicKey).opening);
    expect({ failure, written: a.written.length, resets: a.resets }).toEqual({
      failure: "identity_refused",
      written: 1,
      resets: ["violation"],
    });
  });

  it("fails closed when the transport ends before the handshake", async () => {
    const { a, b } = memoryTransportPair();
    b.end();
    expect(await failureOf(openInitiator(a.transport, new Uint8Array(32)).opening)).toBe("closed");
  });

  it("hands drain and ticket notices to the caller and refuses every responder stream", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const resets: Array<string> = [];
    let allRefused: () => void = () => {};
    const refused = new Promise<void>((resolve) => {
      allRefused = resolve;
    });
    const watched = {
      data: () => {},
      end: () => {},
      reset: (code: string) => {
        resets.push(code);
        if (resets.length === 2) allRefused();
      },
      credit: () => {},
    };
    const heard = initiatorHooks();
    serveResponder(b.transport, {
      ...pinned,
      features: MESH_FEATURE_RESUME,
      afterHandshake: (served) => {
        served.channel.open("http", EMPTY, watched);
        // The ticket comes first: a drained channel holding no stream closes itself.
        ticketNotice(pinned)(served);
        served.channel.open("control", encoder.encode("drain"), watched);
      },
    });
    await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard }).opening;
    await heard.ticket;
    await refused;
    expect({ drains: heard.heard.drains, tickets: heard.heard.tickets, resets }).toEqual({
      drains: 1,
      tickets: [TEST_TICKET],
      resets: ["refused", "refused"],
    });
  });

  it("closes the channel with a violation when the transport is told one", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const heard = initiatorHooks();
    serveResponder(b.transport, {
      ...pinned,
      features: 0,
      // A keepalive answer the initiator never asked for, on a channel that agreed none.
      afterHandshake: (served) =>
        served.raw({ type: "pong", streamId: 0, data: new Uint8Array(8) }),
    });
    await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard }).opening;
    await heard.closed;
    expect({ resets: a.resets, closes: heard.heard.closes.length }).toEqual({
      resets: ["violation"],
      closes: 1,
    });
    expect(heard.heard.closes[0]).toMatchObject({ reason: "malformed_frame" });
  });

  it("closes a channel whose responder offered keepalives and then pings", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const heard = initiatorHooks();
    serveResponder(b.transport, {
      ...pinned,
      features: MESH_FEATURE_KEEPALIVE,
      afterHandshake: (served) =>
        served.raw({ type: "ping", streamId: 0, data: new Uint8Array(8) }),
    });
    await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard }).opening;
    await heard.closed;
    expect(a.resets).toEqual(["violation"]);
    expect(heard.heard.closes[0]).toMatchObject({ reason: "malformed_frame" });
  });

  it("closes the channel when the responder ends the transport", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const heard = initiatorHooks();
    serveResponder(b.transport, { ...pinned, features: 0 });
    const channel = await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard })
      .opening;
    b.end();
    await heard.closed;
    expect({ closed: channel.closed, closes: heard.heard.closes }).toEqual({
      closed: true,
      closes: [undefined],
    });
  });

  it("closes the channel when a write fails", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    let broken = false;
    const failing: MeshRecordTransport = {
      read: () => a.transport.read(),
      write: (data) => (broken ? Promise.reject(new Error("gone")) : a.transport.write(data)),
      reset: (reason) => a.transport.reset(reason),
    };
    const heard = initiatorHooks();
    serveResponder(b.transport, { ...pinned, features: 0 });
    const channel = await openInitiator(failing, pinned.identity.publicKey, { hooks: heard })
      .opening;
    broken = true;
    channel.send(channel.open("http", EMPTY, silentStream), encoder.encode("x"));
    await heard.closed;
    expect(channel.closed).toBe(true);
  });

  it("closes without a violation when closed here", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, { ...pinned, features: 0 });
    const channel = await openInitiator(a.transport, pinned.identity.publicKey).opening;
    channel.close();
    expect(a.resets).toEqual(["local"]);
  });
});

describe("a resumption", () => {
  const resumptionFor = (pinned: ReturnType<typeof pinnedResponder>, notAfter = NOW + 60) => ({
    ticket: TEST_TICKET,
    staticPublicKey: pinned.staticKey.publicKey,
    notAfter,
  });

  it("is answered at once with the reply, the ticket encrypted inside the early message", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const started = startMeshResumption({
      resumption: resumptionFor(pinned),
      nowSeconds: NOW,
      crypto: seededRandom().crypto,
    });
    if (started === undefined) throw new Error("no resumption");
    const early = Result.getOrThrow(Base64Url.decode(started.field));
    const served = serveResponder(b.transport, { ...pinned, features: 0, early });
    await openInitiator(a.transport, pinned.identity.publicKey, { resumption: started }).opening;
    expect((await served.ready).ticket).toEqual(TEST_TICKET);
    // Nothing goes back on the transport before the reply: no certificate, no second first message.
    expect(a.written).toEqual([]);
    expect(started.field.includes(Base64Url.encode(TEST_TICKET))).toBe(false);
  });

  it("goes on as an ordinary handshake when a certificate comes instead of the reply", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const started = startMeshResumption({
      resumption: resumptionFor(pinned),
      nowSeconds: NOW,
      crypto: seededRandom().crypto,
    });
    if (started === undefined) throw new Error("no resumption");
    // An earlier responder, or one that took nothing from the early message: a certificate first.
    const served = serveResponder(b.transport, { ...pinned, features: 0 });
    await openInitiator(a.transport, pinned.identity.publicKey, { resumption: started }).opening;
    expect((await served.ready).ticket).toBeUndefined();
  });

  it("is not started once the certificate kept with it has expired", () => {
    const pinned = pinnedResponder();
    expect(
      startMeshResumption({
        resumption: resumptionFor(pinned, NOW),
        nowSeconds: NOW,
        crypto: seededRandom().crypto,
      }),
    ).toBeUndefined();
  });

  it("carries a field the responder reads back as exactly one early first message", () => {
    const pinned = pinnedResponder();
    const started = startMeshResumption({
      resumption: resumptionFor(pinned),
      nowSeconds: NOW,
      crypto: seededRandom().crypto,
    });
    if (started === undefined) throw new Error("no resumption");
    expect(meshEarlyFirstMessage(started.field)).toHaveLength(MESH_EARLY_FIRST_MESSAGE_BYTES);
    // An earlier build's clear ticket, a padded spelling, a truncated one and canonical fields of
    // any other size (an empty-payload message among them) are no early message.
    for (const field of [
      Base64Url.encode(TEST_TICKET),
      ...[48, MESH_EARLY_FIRST_MESSAGE_BYTES - 1, MESH_EARLY_FIRST_MESSAGE_BYTES + 1].map((size) =>
        Base64Url.encode(new Uint8Array(size).fill(5)),
      ),
      `${started.field}=`,
      started.field.slice(1),
      undefined,
    ]) {
      expect(meshEarlyFirstMessage(field)).toBeUndefined();
    }
  });

  it("is announced by the initiator only to a responder that offered it", async () => {
    for (const features of [0, MESH_FEATURE_RESUME]) {
      const pinned = pinnedResponder();
      const { a, b } = memoryTransportPair();
      let sentinel: () => void = () => {};
      const reached = new Promise<void>((resolve) => {
        sentinel = resolve;
      });
      const served = serveResponder(b.transport, {
        ...pinned,
        features,
        accept: (_streamId, kind) => {
          if (kind === "http") sentinel();
          return undefined;
        },
      });
      const channel = await openInitiator(a.transport, pinned.identity.publicKey).opening;
      // Opened after any announcement, so the responder has read one by the time it sees this.
      channel.open("http", new Uint8Array(0), {
        data: () => {},
        end: () => {},
        reset: () => {},
        credit: () => {},
      });
      await reached;
      expect((await served.ready).notices.includes(RESUME_NOTICE)).toBe(
        features === MESH_FEATURE_RESUME,
      );
    }
  });

  it("keeps a ticket only with a certificate for this channel's key, from a responder that offered it", async () => {
    const pinned = pinnedResponder();
    const other = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const heard = initiatorHooks();
    serveResponder(b.transport, {
      ...pinned,
      features: MESH_FEATURE_RESUME,
      afterHandshake: (served) => {
        const ticket = Base64Url.encode(TEST_TICKET);
        const certificate = (of: typeof pinned) => Base64Url.encode(of.certificate.subarray(2));
        for (const notice of [
          `ticket ${Base64Url.encode(TEST_TICKET.slice(1))} ${certificate(pinned)}`,
          `ticket ${ticket}`,
          `ticket ${ticket} ${certificate(other)}`,
          // The pinned identity's, but for another static key than this channel's.
          `ticket ${ticket} ${Base64Url.encode(
            certificateRecordFor({
              identityPrivateKey: pinned.identity.privateKey,
              staticPublicKey: other.staticKey.publicKey,
              notAfter: NOW + 60,
            }).subarray(2),
          )}`,
          `ticket ${ticket} ${certificate(pinned)} extra`,
          testTicketNotice(pinned),
        ]) {
          served.channel.open("control", new TextEncoder().encode(notice), {
            data: () => {},
            end: () => {},
            reset: () => {},
            credit: () => {},
          });
        }
      },
    });
    await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard }).opening;
    await heard.ticket;
    expect(heard.heard.resumptions).toEqual([
      { ticket: TEST_TICKET, staticPublicKey: pinned.staticKey.publicKey, notAfter: NOW + 60 },
    ]);
  });

  it("ignores every ticket notice from a responder that did not offer resumption", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const heard = initiatorHooks();
    let refused: () => void = () => {};
    const noticeRefused = new Promise<void>((resolve) => {
      refused = resolve;
    });
    serveResponder(b.transport, {
      ...pinned,
      features: 0,
      afterHandshake: (served) =>
        served.channel.open("control", new TextEncoder().encode(testTicketNotice(pinned)), {
          data: () => {},
          end: () => {},
          reset: () => refused(),
          credit: () => {},
        }),
    });
    await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard }).opening;
    // Refused once read, so the initiator has seen it by now.
    await noticeRefused;
    expect(heard.heard.tickets).toEqual([]);
  });
});

describe("an earlier responder", () => {
  it("is resumed with as any responder is, and the attempt goes on as an ordinary channel", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const started = startMeshResumption({
      resumption: {
        ticket: TEST_TICKET,
        staticPublicKey: pinned.staticKey.publicKey,
        notAfter: NOW + 60,
      },
      nowSeconds: NOW,
      crypto: seededRandom().crypto,
    });
    if (started === undefined) throw new Error("no resumption");
    // It reads the field as a ticket of its own, finds none, and sends its certificate; it offers
    // keepalives and `ws` streams but no resumption, and still sends a ticket notice.
    const heard = initiatorHooks();
    let refused: () => void = () => {};
    const noticeRefused = new Promise<void>((resolve) => {
      refused = resolve;
    });
    const served = serveResponder(b.transport, {
      ...pinned,
      features: MESH_FEATURE_KEEPALIVE,
      afterHandshake: (responder) =>
        responder.channel.open("control", new TextEncoder().encode(testTicketNotice(pinned)), {
          data: () => {},
          end: () => {},
          reset: () => refused(),
          credit: () => {},
        }),
    });
    const channel = await openInitiator(a.transport, pinned.identity.publicKey, {
      resumption: started,
      hooks: heard,
    }).opening;
    expect(channel.closed).toBe(false);
    // Refused once read, so the initiator has seen the notice by now.
    await noticeRefused;
    const responder = await served.ready;
    // An ordinary first message, nothing announced, and its notice not kept, so no early message
    // is ever sent to it.
    expect(responder.ticket).toBeUndefined();
    expect(responder.notices).toEqual([]);
    expect(heard.heard.tickets).toEqual([]);
  });
});

describe("the reply and the certificate", () => {
  it("differ in size, so a resumed initiator tells them apart by size alone", () => {
    const pinned = pinnedResponder();
    expect(pinned.certificate.length - 2).toBeGreaterThan(MESH_REPLY_BYTES);
    // Every certificate carries its Ed25519 signature in base64url, alone longer than a reply.
    expect(Base64Url.encode(new Uint8Array(64)).length).toBeGreaterThan(MESH_REPLY_BYTES);
  });
});

describe("keepalives", () => {
  it("ping only a quiet route, and only when the responder offered them", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const heard = initiatorHooks();
    serveResponder(b.transport, {
      ...pinned,
      features: MESH_SUPPORTED_FEATURES,
      afterHandshake: ticketNotice(pinned),
    });
    await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard }).opening;
    await heard.ticket;
    const [timer] = heard.heard.timers;
    if (timer === undefined) throw new Error("no keepalive timer");
    const before = a.written.length;
    // The notice arrived within this interval, so the route is alive and is not probed.
    timer.tick();
    expect(a.written.length).toBe(before);
    // Nothing since: the route is quiet, and gets one PING.
    timer.tick();
    expect(a.written.length).toBe(before + 1);
  });

  it("report a dark route once, after the miss limit, and close it", async () => {
    const pinned = pinnedResponder();
    let dark = false;
    const { a, b } = memoryTransportPair({ towardsB: () => !dark });
    const heard = initiatorHooks();
    serveResponder(b.transport, { ...pinned, features: MESH_SUPPORTED_FEATURES });
    const channel = await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard })
      .opening;
    dark = true;
    const [timer] = heard.heard.timers;
    if (timer === undefined) throw new Error("no keepalive timer");
    for (let miss = 0; miss < MESH_KEEPALIVE_MAX_MISSES; miss += 1) timer.tick();
    expect({ missed: heard.heard.missed, closed: channel.closed }).toEqual({
      missed: 0,
      closed: false,
    });
    timer.tick();
    timer.tick();
    // The hook runs in its own microtask.
    await Promise.resolve();
    expect({ missed: heard.heard.missed, closed: channel.closed, stopped: timer.stopped }).toEqual({
      missed: 1,
      closed: true,
      stopped: true,
    });
  });
});

describe("randomness", () => {
  it("draws the ephemeral key from the function given, with no crypto global", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, { ...pinned, features: 0 });
    const seeded = seededRandom(7);
    const descriptor = Object.getOwnPropertyDescriptor(globalThis, "crypto");
    Object.defineProperty(globalThis, "crypto", { value: undefined, configurable: true });
    try {
      await openInitiator(a.transport, pinned.identity.publicKey, { crypto: seeded.crypto })
        .opening;
    } finally {
      if (descriptor !== undefined) Object.defineProperty(globalThis, "crypto", descriptor);
    }
    const [draw] = seeded.draws;
    if (draw === undefined) throw new Error("nothing drawn");
    // The key on the wire is the public half of the one draw, so no other source supplied it.
    const first = createMeshRecordReader().push(a.written[0] ?? EMPTY)[0];
    expect({ draws: seeded.draws.length, ephemeral: first?.slice(0, 32) }).toEqual({
      draws: 1,
      ephemeral: x25519.getPublicKey(draw),
    });
  });

  it.each([
    [
      "throws",
      () => {
        throw new Error("no entropy");
      },
    ],
    ["gives too few bytes", (length: number) => new Uint8Array(length - 1)],
    ["gives too many bytes", (length: number) => new Uint8Array(length + 1)],
  ])("fails typed, writing nothing, when the source %s", async (_name, randomBytes) => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, { ...pinned, features: 0 });
    const failure = await failureOf(
      openInitiator(a.transport, pinned.identity.publicKey, {
        crypto: nobleMeshCrypto(randomBytes),
      }).opening,
    );
    expect({ failure, written: a.written.length, resets: a.resets }).toEqual({
      failure: "random_failed",
      written: 0,
      resets: ["local"],
    });
  });
});

describe("the crypto provider", () => {
  it("carries every primitive the initiator's handshake and transport use", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const used = new Map<string, number>();
    const base = seededRandom().crypto;
    const counted = Object.fromEntries(
      Object.entries(nobleMeshPrimitives).map(([name, primitive]) => [
        name,
        (...args: ReadonlyArray<Uint8Array | number>) => {
          used.set(name, (used.get(name) ?? 0) + 1);
          return Reflect.apply(primitive, nobleMeshPrimitives, args);
        },
      ]),
    );
    const crypto: MeshCrypto = { ...base, ...counted };
    serveResponder(b.transport, {
      ...pinned,
      features: MESH_FEATURE_RESUME,
      afterHandshake: ticketNotice(pinned),
    });
    const heard = initiatorHooks();
    await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard, crypto }).opening;
    await heard.ticket;
    expect([...used.keys()].toSorted()).toEqual(Object.keys(nobleMeshPrimitives).toSorted());
  });
});

describe("the transport cipher", () => {
  it("seals and opens every record after the handshake through the provider", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const sealed: Array<number> = [];
    const opened: Array<number> = [];
    const crypto: MeshCrypto = {
      ...seededRandom().crypto,
      chachaSeal: (...args) => {
        sealed.push(args[3].length);
        return nobleMeshPrimitives.chachaSeal(...args);
      },
      chachaOpen: (...args) => {
        opened.push(args[3].length);
        return nobleMeshPrimitives.chachaOpen(...args);
      },
    };
    serveResponder(b.transport, {
      ...pinned,
      features: MESH_FEATURE_RESUME,
      afterHandshake: ticketNotice(pinned),
    });
    const heard = initiatorHooks();
    const channel = await openInitiator(a.transport, pinned.identity.publicKey, {
      hooks: heard,
      crypto,
    }).opening;
    const atOpen = { sealed: sealed.length, opened: opened.length };
    await heard.ticket;
    channel.send(channel.open("http", EMPTY, silentStream), encoder.encode("x"));
    // The ticket notice came in as one transport record; its refusal, the OPEN and the DATA went out.
    expect({
      sealed: sealed.length - atOpen.sealed,
      opened: opened.length - atOpen.opened,
    }).toEqual({ sealed: 3, opened: 1 });
  });
});

describe("cost", () => {
  it("is three X25519 operations per handshake on each side", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const initiatorCalls: Array<string> = [];
    const counting: MeshCrypto = {
      ...seededRandom().crypto,
      x25519PublicKey: (privateKey) => {
        initiatorCalls.push("public");
        return nobleMeshPrimitives.x25519PublicKey(privateKey);
      },
      x25519SharedSecret: (privateKey, publicKey) => {
        initiatorCalls.push("agree");
        return nobleMeshPrimitives.x25519SharedSecret(privateKey, publicKey);
      },
    };
    const derive = vi.spyOn(x25519, "getPublicKey");
    const agree = vi.spyOn(x25519, "getSharedSecret");
    try {
      serveResponder(b.transport, { ...pinned, features: 0 });
      await openInitiator(a.transport, pinned.identity.publicKey, { crypto: counting }).opening;
      // noble sees the initiator's three through the provider, and the responder's three.
      expect({
        initiator: initiatorCalls.length,
        all: derive.mock.calls.length + agree.mock.calls.length,
      }).toEqual({ initiator: 3, all: 6 });
    } finally {
      derive.mockRestore();
      agree.mockRestore();
    }
  });
});
