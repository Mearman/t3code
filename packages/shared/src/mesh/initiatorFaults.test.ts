import { describe, expect, it } from "@effect/vitest";
import { vi } from "vite-plus/test";

import { generateNoiseKeyPair } from "./keys.testkit.ts";
import {
  createMeshRecordReader,
  MESH_CERTIFICATE_MAX_BYTES,
  MESH_FEATURE_KEEPALIVE,
  MESH_FEATURE_RESUME,
  MESH_MAX_REFUSED_STREAMS,
  meshRecord,
} from "./channel.ts";
import { type MeshCrypto, nobleMeshCrypto } from "./crypto.ts";
import { signMeshStaticKeyCertificate } from "./identity.ts";
import {
  certificateRecordFor,
  environmentId,
  failureOf,
  initiatorHooks,
  memoryTransportPair,
  NOW,
  openInitiator,
  pinnedResponder,
  seededRandom,
  serveResponder,
  TEST_TICKET,
  testTicketNotice,
} from "./initiator.testkit.ts";
import { MESH_KEEPALIVE_MAX_MISSES } from "./keepalive.ts";
import { createNkResponderWith } from "./noise.ts";
import type { MeshRecordTransport } from "./transport.ts";

const encoder = new TextEncoder();
const EMPTY = new Uint8Array(0);
const silentStream = { data: () => {}, end: () => {}, reset: () => {}, credit: () => {} };

/** Runs microtasks as usual, collecting what any of them throws instead of letting it escape. */
function collectingMicrotaskErrors() {
  const errors: Array<unknown> = [];
  let caught: () => void = () => {};
  const first = new Promise<void>((resolve) => {
    caught = resolve;
  });
  const original = queueMicrotask;
  const spy = vi.spyOn(globalThis, "queueMicrotask").mockImplementation((task) =>
    original(() => {
      try {
        task();
      } catch (error) {
        errors.push(error);
        caught();
      }
    }),
  );
  return { errors, first, [Symbol.dispose]: () => spy.mockRestore() };
}

const bug = new Error("caller bug");

describe("a fault on this side during the handshake", () => {
  it("rejects typed and resets the transport when a primitive throws on this side's own input", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, { ...pinned, features: 0 });
    // Deriving this side's ephemeral public key reads nothing the responder sent; an agreement that throws is internal too, tested apart below.
    const crypto: MeshCrypto = {
      ...seededRandom().crypto,
      x25519PublicKey: () => {
        throw new Error("native module failed");
      },
    };
    const failure = await failureOf(
      openInitiator(a.transport, pinned.identity.publicKey, { crypto }).opening,
    );
    expect({ failure, written: a.written.length, resets: a.resets }).toEqual({
      failure: "internal",
      written: 0,
      resets: ["local"],
    });
  });

  it("rejects typed and resets the transport when the keepalive timer throws", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, { ...pinned, features: MESH_FEATURE_KEEPALIVE });
    const failure = await failureOf(
      openInitiator(a.transport, pinned.identity.publicKey, {
        every: () => {
          throw new Error("timer bug");
        },
      }).opening,
    );
    expect({ failure, resets: a.resets }).toEqual({ failure: "internal", resets: ["local"] });
  });

  it("fails random_failed, writing nothing, when the source gives something other than bytes", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, { ...pinned, features: 0 });
    // A JavaScript caller can hand back anything: here something of the right length that is no Uint8Array.
    const notBytes = (length: number) =>
      new Proxy(new Uint8Array(length), { getPrototypeOf: () => Array.prototype });
    const failure = await failureOf(
      openInitiator(a.transport, pinned.identity.publicKey, { crypto: nobleMeshCrypto(notBytes) })
        .opening,
    );
    expect({ failure, written: a.written.length, resets: a.resets }).toEqual({
      failure: "random_failed",
      written: 0,
      resets: ["local"],
    });
  });

  it("fails closed when the first message cannot be written", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, { ...pinned, features: 0 });
    const failing: MeshRecordTransport = {
      read: () => a.transport.read(),
      write: () => Promise.reject(new Error("gone")),
      reset: (reason) => a.transport.reset(reason),
    };
    expect(await failureOf(openInitiator(failing, pinned.identity.publicKey).opening)).toBe(
      "closed",
    );
  });
});

describe("a hook that throws", () => {
  // A drained channel holding no stream closes itself, as this side's own close, never the responder's violation.
  it.each([
    ["onDrain", "drain", { closed: true, resets: ["local"] }],
    ["onTicket", "ticket", { closed: false, resets: [] }],
  ] as const)(
    "in %s is never read as the responder's violation, and surfaces as the caller's",
    async (hook, text, after) => {
      using microtasks = collectingMicrotaskErrors();
      const pinned = pinnedResponder();
      const { a, b } = memoryTransportPair();
      let refused: () => void = () => {};
      const noticeRefused = new Promise<void>((resolve) => {
        refused = resolve;
      });
      serveResponder(b.transport, {
        ...pinned,
        features: MESH_FEATURE_RESUME,
        afterHandshake: (served) =>
          served.channel.open(
            "control",
            encoder.encode(text === "ticket" ? testTicketNotice(pinned) : text),
            {
              ...silentStream,
              reset: () => refused(),
            },
          ),
      });
      const channel = await openInitiator(a.transport, pinned.identity.publicKey, {
        [hook]: () => {
          throw bug;
        },
      }).opening;
      await noticeRefused;
      await microtasks.first;
      expect({ closed: channel.closed, resets: a.resets, errors: microtasks.errors }).toEqual({
        ...after,
        errors: [bug],
      });
    },
  );

  it("in onMissed still closes the dark route's channel, and surfaces as the caller's", async () => {
    using microtasks = collectingMicrotaskErrors();
    const pinned = pinnedResponder();
    let dark = false;
    const { a, b } = memoryTransportPair({ towardsB: () => !dark });
    serveResponder(b.transport, { ...pinned, features: MESH_FEATURE_KEEPALIVE });
    const heard = initiatorHooks();
    const channel = await openInitiator(a.transport, pinned.identity.publicKey, {
      hooks: heard,
      onMissed: () => {
        throw bug;
      },
    }).opening;
    dark = true;
    const [timer] = heard.heard.timers;
    if (timer === undefined) throw new Error("no keepalive timer");
    // A check past the miss limit reports the route, so the hook's throw would escape the timer were it called there.
    for (let check = 0; check <= MESH_KEEPALIVE_MAX_MISSES + 1; check += 1) timer.tick();
    await microtasks.first;
    expect({ closed: channel.closed, resets: a.resets, errors: microtasks.errors }).toEqual({
      closed: true,
      resets: ["local"],
      errors: [bug],
    });
  });

  it("in onClose after a violation still resets the transport, and surfaces as the caller's", async () => {
    using microtasks = collectingMicrotaskErrors();
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, {
      ...pinned,
      features: 0,
      afterHandshake: (served) =>
        served.raw({ type: "pong", streamId: 0, data: new Uint8Array(8) }),
    });
    let closeCalled: () => void = () => {};
    const closing = new Promise<void>((resolve) => {
      closeCalled = resolve;
    });
    const channel = await openInitiator(a.transport, pinned.identity.publicKey, {
      onClose: () => {
        closeCalled();
        throw bug;
      },
    }).opening;
    await closing;
    await Promise.resolve();
    expect({ closed: channel.closed, resets: a.resets, errors: microtasks.errors }).toEqual({
      closed: true,
      resets: ["violation"],
      errors: [bug],
    });
  });
});

describe("a fault on this side while reading the reply or the certificate", () => {
  it("is internal, not identity_refused, when a primitive throws while reading the reply", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, { ...pinned, features: 0 });
    const base = seededRandom().crypto;
    // The first HKDF is the first message's; the reply's is the second.
    let calls = 0;
    const crypto: MeshCrypto = {
      ...base,
      hkdfSha256: (...args) => {
        calls += 1;
        if (calls > 1) throw new Error("native module failed");
        return base.hkdfSha256(...args);
      },
    };
    const failure = await failureOf(
      openInitiator(a.transport, pinned.identity.publicKey, { crypto }).opening,
    );
    expect({ failure, resets: a.resets }).toEqual({ failure: "internal", resets: ["local"] });
  });

  it("is internal when the provider's key agreement throws for a key that is usable", async () => {
    for (const failingCall of [1, 2]) {
      const pinned = pinnedResponder();
      const { a, b } = memoryTransportPair();
      serveResponder(b.transport, { ...pinned, features: 0 });
      const base = seededRandom().crypto;
      // The first agreement is with the certified static key, the second with the reply's ephemeral key.
      let calls = 0;
      const crypto: MeshCrypto = {
        ...base,
        x25519SharedSecret: (...args) => {
          calls += 1;
          if (calls === failingCall) throw new Error("native module failed");
          return base.x25519SharedSecret(...args);
        },
      };
      const failure = await failureOf(
        openInitiator(a.transport, pinned.identity.publicKey, { crypto }).opening,
      );
      expect({ failingCall, failure, resets: a.resets }).toEqual({
        failingCall,
        failure: "internal",
        resets: ["local"],
      });
    }
  });

  it("is identity_refused for a small-order key in the reply, found before any provider call", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    void b.transport.write(pinned.certificate);
    void (async () => {
      const chunk = await b.transport.read();
      const [first] = createMeshRecordReader().push(chunk ?? EMPTY);
      if (first === undefined) return;
      // An ephemeral key of order 4 (u = 1), followed by bytes of an encrypted payload's shape.
      const reply = new Uint8Array(32 + 4 + 16);
      reply[0] = 1;
      void b.transport.write(meshRecord(reply));
    })();
    const base = seededRandom().crypto;
    let calls = 0;
    const crypto: MeshCrypto = {
      ...base,
      // A provider that would fail any agreement after the first: the reply's key must be refused without asking it.
      x25519SharedSecret: (...args) => {
        calls += 1;
        if (calls > 1) throw new Error("the provider was asked");
        return base.x25519SharedSecret(...args);
      },
    };
    const failure = await failureOf(
      openInitiator(a.transport, pinned.identity.publicKey, { crypto }).opening,
    );
    expect({ failure, calls, resets: a.resets }).toEqual({
      failure: "identity_refused",
      calls: 1,
      resets: ["violation"],
    });
  });

  it.each([
    ["all zeros", new Uint8Array(32)],
    ["the point u = 1", Uint8Array.from({ length: 32 }, (_, index) => (index === 0 ? 1 : 0))],
  ])(
    "is identity_refused, writing nothing, when the pinned identity certifies an unusable static key (%s)",
    async (_name, staticPublicKey) => {
      const pinned = pinnedResponder();
      const { a, b } = memoryTransportPair();
      serveResponder(b.transport, {
        ...pinned,
        features: 0,
        certificate: certificateRecordFor({
          identityPrivateKey: pinned.identity.privateKey,
          staticPublicKey,
        }),
      });
      const failure = await failureOf(
        openInitiator(a.transport, pinned.identity.publicKey).opening,
      );
      expect({ failure, written: a.written.length, resets: a.resets }).toEqual({
        failure: "identity_refused",
        written: 0,
        resets: ["violation"],
      });
    },
  );

  it.each([
    ["a clock reading that is not whole seconds", { nowSeconds: NOW + 0.5 }],
    ["a pinned identity key of the wrong length", { identityPublicKey: new Uint8Array(31) }],
  ] as const)(
    "is invalid_input, writing nothing, for %s, which no other route or retry can cure",
    async (_name, input) => {
      const pinned = pinnedResponder();
      const { a, b } = memoryTransportPair();
      serveResponder(b.transport, { ...pinned, features: 0 });
      const failure = await failureOf(
        openInitiator(a.transport, pinned.identity.publicKey, input).opening,
      );
      expect({ failure, written: a.written.length, resets: a.resets }).toEqual({
        failure: "invalid_input",
        written: 0,
        resets: ["local"],
      });
    },
  );
});

describe("a fault after the channel is handed over", () => {
  it("surfaces as the caller's error, not lost", async () => {
    using microtasks = collectingMicrotaskErrors();
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    // A transport whose reset throws, reached when a violation closes the open channel.
    const throwing: MeshRecordTransport = {
      read: () => a.transport.read(),
      write: (data) => a.transport.write(data),
      reset: () => {
        throw bug;
      },
    };
    let violated: () => void = () => {};
    const sent = new Promise<void>((resolve) => {
      violated = resolve;
    });
    serveResponder(b.transport, {
      ...pinned,
      features: 0,
      afterHandshake: (served) => {
        served.raw({ type: "pong", streamId: 0, data: new Uint8Array(8) });
        violated();
      },
    });
    const channel = await openInitiator(throwing, pinned.identity.publicKey).opening;
    await sent;
    await microtasks.first;
    expect({ closed: channel.closed, errors: microtasks.errors }).toEqual({
      closed: true,
      errors: [bug],
    });
  });
});

describe("what the responder sends", () => {
  it("runs the drain hook before it retires the channel, so a woken waiter's fresh channel is not this one", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    let sendDrain: () => void = () => {};
    serveResponder(b.transport, {
      ...pinned,
      features: 0,
      afterHandshake: (served) => {
        sendDrain = () => served.channel.open("control", encoder.encode("drain"), silentStream);
      },
    });
    let retiredWhenHookRan: boolean | undefined;
    let channelSeen: { readonly retired: boolean } | undefined;
    const channel = await openInitiator(a.transport, pinned.identity.publicKey, {
      onDrain: () => {
        retiredWhenHookRan = channelSeen?.retired;
      },
    }).opening;
    channelSeen = channel;
    const woken = channel.whenStreamFreed();
    sendDrain();
    await woken;
    expect({ retiredWhenHookRan, retired: channel.retired }).toEqual({
      retiredWhenHookRan: false,
      retired: true,
    });
  });

  it("retires the channel on a drain notice even when the drain hook throws", async () => {
    using microtasks = collectingMicrotaskErrors();
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    let sendDrain: () => void = () => {};
    serveResponder(b.transport, {
      ...pinned,
      features: 0,
      afterHandshake: (served) => {
        sendDrain = () => served.channel.open("control", encoder.encode("drain"), silentStream);
      },
    });
    const channel = await openInitiator(a.transport, pinned.identity.publicKey, {
      onDrain: () => {
        throw bug;
      },
    }).opening;
    sendDrain();
    await microtasks.first;
    expect({ retired: channel.retired, errors: microtasks.errors }).toEqual({
      retired: true,
      errors: [bug],
    });
  });

  it("retires the channel on a drain notice, waking whatever waits for a stream there", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    let sendDrain: () => void = () => {};
    serveResponder(b.transport, {
      ...pinned,
      features: 0,
      afterHandshake: (served) => {
        sendDrain = () => served.channel.open("control", encoder.encode("drain"), silentStream);
      },
    });
    const channel = await openInitiator(a.transport, pinned.identity.publicKey).opening;
    const woken = channel.whenStreamFreed();
    expect(channel.retired).toBe(false);
    sendDrain();
    await woken;
    // It held no stream, so it closed itself as well.
    expect({ retired: channel.retired, closed: channel.closed }).toEqual({
      retired: true,
      closed: true,
    });
  });

  it("is read as a ticket only after the notice's separator", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const heard = initiatorHooks();
    let refusals = 0;
    let bothRefused: () => void = () => {};
    const refused = new Promise<void>((resolve) => {
      bothRefused = resolve;
    });
    const counting = {
      ...silentStream,
      reset: () => {
        refusals += 1;
        if (refusals === 2) bothRefused();
      },
    };
    serveResponder(b.transport, {
      ...pinned,
      features: MESH_FEATURE_RESUME,
      afterHandshake: (served) => {
        served.channel.open(
          "control",
          encoder.encode(testTicketNotice(pinned).replace(" ", "")),
          counting,
        );
        served.channel.open("control", encoder.encode(testTicketNotice(pinned)), counting);
      },
    });
    await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard }).opening;
    await refused;
    await heard.ticket;
    expect(heard.heard.tickets).toEqual([TEST_TICKET]);
  });

  it("is read as a notice only on a control stream", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const heard = initiatorHooks();
    let refusals = 0;
    let allRefused: () => void = () => {};
    const refused = new Promise<void>((resolve) => {
      allRefused = resolve;
    });
    const counting = {
      ...silentStream,
      reset: () => {
        refusals += 1;
        if (refusals === 2) allRefused();
      },
    };
    serveResponder(b.transport, {
      ...pinned,
      features: MESH_FEATURE_RESUME,
      afterHandshake: (served) => {
        served.channel.open("http", encoder.encode("drain"), counting);
        served.channel.open("http", encoder.encode(testTicketNotice(pinned)), counting);
      },
    });
    await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard }).opening;
    await refused;
    expect({ drains: heard.heard.drains, tickets: heard.heard.tickets }).toEqual({
      drains: 0,
      tickets: [],
    });
  });

  it("is refused as a certificate when it is not JSON, and nothing is written", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    serveResponder(b.transport, {
      ...pinned,
      certificate: meshRecord(encoder.encode("not json")),
      features: 0,
    });
    const failure = await failureOf(openInitiator(a.transport, pinned.identity.publicKey).opening);
    expect({ failure, written: a.written.length }).toEqual({
      failure: "identity_refused",
      written: 0,
    });
  });

  it("is refused as a certificate when longer than the certificate bound, unread", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const certificate = signMeshStaticKeyCertificate({
      identityPrivateKey: pinned.identity.privateKey,
      environmentId,
      staticPublicKey: pinned.staticKey.publicKey,
      notAfter: NOW + 60,
    });
    // A genuine certificate padded past the bound with whitespace JSON ignores.
    const padded = encoder.encode(
      `${JSON.stringify(certificate)}${" ".repeat(MESH_CERTIFICATE_MAX_BYTES)}`,
    );
    serveResponder(b.transport, { ...pinned, certificate: meshRecord(padded), features: 0 });
    const failure = await failureOf(openInitiator(a.transport, pinned.identity.publicKey).opening);
    expect({ failure, written: a.written.length }).toEqual({
      failure: "identity_refused",
      written: 0,
    });
  });

  it.each([0, 1, 2, 3])(
    "refuses a reply of %i payload bytes from the certified key as malformed, not as an impostor",
    async (length) => {
      const pinned = pinnedResponder();
      const { a, b } = memoryTransportPair();
      void b.transport.write(pinned.certificate);
      void (async () => {
        const chunk = await b.transport.read();
        const [first] = createMeshRecordReader().push(chunk ?? EMPTY);
        if (first === undefined) return;
        const responder = createNkResponderWith({
          staticKey: pinned.staticKey,
          ephemeralPrivateKey: generateNoiseKeyPair().privateKey,
        });
        responder.readFirst(first);
        void b.transport.write(
          meshRecord(responder.writeSecond(new Uint8Array(length).fill(0xff)).message),
        );
      })();
      const failure = await failureOf(
        openInitiator(a.transport, pinned.identity.publicKey).opening,
      );
      expect({ failure, resets: a.resets }).toEqual({
        failure: "malformed_reply",
        resets: ["violation"],
      });
    },
  );
});

describe("a responder that floods the initiator with streams", () => {
  it("gets a bounded number of refusals written back, then the channel closes as a violation", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const heard = initiatorHooks();
    const flood = 10 * MESH_MAX_REFUSED_STREAMS;
    serveResponder(b.transport, {
      ...pinned,
      features: 0,
      afterHandshake: (served) => {
        for (let index = 0; index < flood; index += 1) {
          served.raw({ type: "open", streamId: 2 * index + 2, kind: "http", head: EMPTY });
        }
      },
    });
    // Each write the initiator makes after the handshake is counted, and the wait ends at the close or at one write past the bound, whichever comes first, so a missing bound fails on the count, not on the test timeout.
    let writes = 0;
    let open = false;
    let overrun: () => void = () => {};
    const pastBound = new Promise<void>((resolve) => {
      overrun = resolve;
    });
    const counting: MeshRecordTransport = {
      read: () => a.transport.read(),
      write: (data) => {
        if (open) {
          writes += 1;
          if (writes > MESH_MAX_REFUSED_STREAMS) overrun();
        }
        return a.transport.write(data);
      },
      reset: (reason) => a.transport.reset(reason),
    };
    const channel = await openInitiator(counting, pinned.identity.publicKey, { hooks: heard })
      .opening;
    open = true;
    await Promise.race([heard.closed, pastBound]);
    expect({
      refusals: writes,
      closed: channel.closed,
      resets: a.resets,
      violation: heard.heard.closes[0],
    }).toEqual({
      refusals: MESH_MAX_REFUSED_STREAMS,
      closed: true,
      resets: ["violation"],
      violation: expect.objectContaining({ reason: "stream_state" }),
    });
  });
});

describe("closing the channel here", () => {
  it("runs onClose and resets the transport once, however often it is called", async () => {
    const pinned = pinnedResponder();
    const { a, b } = memoryTransportPair();
    const heard = initiatorHooks();
    serveResponder(b.transport, { ...pinned, features: 0 });
    const channel = await openInitiator(a.transport, pinned.identity.publicKey, { hooks: heard })
      .opening;
    channel.close();
    channel.close();
    await heard.closed;
    await Promise.resolve();
    expect({ closes: heard.heard.closes, resets: a.resets }).toEqual({
      closes: [undefined],
      resets: ["local"],
    });
  });
});
