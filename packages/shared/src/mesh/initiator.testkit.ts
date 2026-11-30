import { EnvironmentId } from "@t3tools/contracts";
import * as Base64Url from "effect/encoding/Base64Url";

import {
  acceptMeshEarlyFirstMessage,
  acceptMeshInitiator,
  type MeshAcceptedInitiator,
  createMeshChannel,
  createMeshRecordReader,
  decodeMeshFeatures,
  MESH_TICKET_BYTES,
  meshCertificateRecord,
  type MeshChannel,
  type MeshChannelStreamHandlers,
  meshRecord,
} from "./channel.ts";
import { generateMeshIdentityKeyPair, generateNoiseKeyPair } from "./keys.testkit.ts";
import { type MeshCrypto, nobleMeshCrypto } from "./crypto.ts";
import { signMeshStaticKeyCertificate } from "./identity.ts";
import { isMeshInitiatorError, type MeshInitiatorOptions, openMeshInitiator } from "./initiator.ts";
import type { MeshResumption } from "./resumption.ts";
import { encodeMeshFrame, type MeshFrame, type MeshStreamKind } from "./mux.ts";
import { createNkInitiatorWith, type NoiseKeyPair, type NoiseTransport } from "./noise.ts";
import type { MeshRecordTransport } from "./transport.ts";

export const environmentId = EnvironmentId.make("environment-box");
export const NOW = 1_800_000_000;

// Taken once, so a test that removes the global still has a working responder beside the initiator it checks.
const webCrypto = globalThis.crypto;

/** The primitives with fresh randomness from the test runner's Web Crypto: fresh keys for every handshake. */
const testMeshCrypto = nobleMeshCrypto((length) =>
  webCrypto.getRandomValues(new Uint8Array(length)),
);

/** A seeded, deterministic random-bytes function, and every draw it gave. */
export function seededRandom(seed = 1) {
  let state = seed;
  const draws: Array<Uint8Array> = [];
  const randomBytes = (length: number) => {
    const bytes = new Uint8Array(length);
    for (let index = 0; index < length; index += 1) {
      state = (state * 1_103_515_245 + 12_345) % 2 ** 31;
      bytes[index] = state & 0xff;
    }
    draws.push(bytes.slice());
    return bytes;
  };
  return { randomBytes, draws, crypto: nobleMeshCrypto(randomBytes) };
}

/** One end of an in-memory pair, with what it wrote and how it was reset. */
export interface MemoryEnd {
  readonly transport: MeshRecordTransport;
  readonly written: Array<Uint8Array>;
  readonly resets: Array<"violation" | "local">;
  /** Ends this direction, as a peer closing its socket. */
  end(): void;
}

/**
 * Two transports joined in memory. Each write reaches the other end in a later microtask, in order. `filter` sees every write towards `b` and may drop it, as a dark route does. A reset on either end ends both.
 */
export function memoryTransportPair(
  options: { readonly towardsB?: (bytes: Uint8Array) => boolean } = {},
) {
  const make = () => {
    const queue: Array<Uint8Array> = [];
    let ended = false;
    let broken = false;
    let reader: ((bytes: Uint8Array | undefined) => void) | undefined;
    let fail: ((error: Error) => void) | undefined;
    const deliver = () => {
      if (reader === undefined) return;
      if (broken) {
        reader = undefined;
        return fail?.(new Error("reset"));
      }
      const chunk = queue.shift();
      if (chunk !== undefined || ended) {
        const resolve = reader;
        reader = undefined;
        resolve(chunk);
      }
    };
    return {
      queue,
      push(bytes: Uint8Array) {
        if (ended || broken) return;
        queue.push(bytes);
        deliver();
      },
      finish() {
        ended = true;
        deliver();
      },
      break() {
        broken = true;
        deliver();
      },
      get broken() {
        return broken;
      },
      read: () =>
        broken
          ? Promise.reject(new Error("reset"))
          : new Promise<Uint8Array | undefined>((resolve, reject) => {
              reader = resolve;
              fail = reject;
              deliver();
            }),
    };
  };
  const inboxA = make();
  const inboxB = make();
  const end = (
    inbox: ReturnType<typeof make>,
    peer: ReturnType<typeof make>,
    allow: (bytes: Uint8Array) => boolean,
  ): MemoryEnd => {
    const written: Array<Uint8Array> = [];
    const resets: Array<"violation" | "local"> = [];
    return {
      written,
      resets,
      end: () => queueMicrotask(() => peer.finish()),
      transport: {
        read: inbox.read,
        write(data) {
          if (inbox.broken) return Promise.reject(new Error("reset"));
          written.push(data);
          if (allow(data)) queueMicrotask(() => peer.push(data));
          return Promise.resolve();
        },
        reset(reason) {
          resets.push(reason ?? "local");
          inbox.break();
          queueMicrotask(() => peer.finish());
        },
      },
    };
  };
  return {
    a: end(inboxA, inboxB, (bytes) => options.towardsB?.(bytes) ?? true),
    b: end(inboxB, inboxA, () => true),
  };
}

/** A certificate record signed as asked, for the responder's first record. */
export function certificateRecordFor(input: {
  readonly identityPrivateKey: Uint8Array;
  readonly staticPublicKey: Uint8Array;
  readonly environmentId?: EnvironmentId;
  readonly notAfter?: number;
}): Uint8Array<ArrayBuffer> {
  return meshCertificateRecord(
    signMeshStaticKeyCertificate({
      identityPrivateKey: input.identityPrivateKey,
      environmentId: input.environmentId ?? environmentId,
      staticPublicKey: input.staticPublicKey,
      notAfter: input.notAfter ?? NOW + 60,
    }),
  );
}

const silent: MeshChannelStreamHandlers = {
  data: () => {},
  end: () => {},
  reset: () => {},
  credit: () => {},
};

/**
 * The shared responder (`acceptMeshInitiator` and a responder channel) over a transport: it sends `certificate`, answers the first message with `staticKey` offering `features`, then runs the channel. `afterHandshake` runs in the same turn as the reply, so whatever it writes shares the reply's delivery.
 */
export function serveResponder(
  transport: MeshRecordTransport,
  options: {
    readonly certificate: Uint8Array<ArrayBuffer>;
    readonly staticKey: NoiseKeyPair;
    readonly features: number;
    readonly accept?: (
      streamId: number,
      kind: MeshStreamKind,
    ) => MeshChannelStreamHandlers | undefined;
    readonly afterHandshake?: (responder: ServedResponder) => void;
    /** Answers the first message with bytes of a reply's shape that nothing derived. */
    readonly forgeReply?: boolean;
    /** The responder's primitives and randomness; fresh randomness from the test runner when not given. */
    readonly crypto?: MeshCrypto;
    /** An early first message the upgrade carried: answered at once, the reply in place of the certificate. */
    readonly early?: Uint8Array;
  },
) {
  const records = createMeshRecordReader();
  const firsts: Array<Uint8Array> = [];
  const closes: Array<unknown> = [];
  let served: ServedResponder | undefined;
  let resolveServed: (served: ServedResponder) => void = () => {};
  const ready = new Promise<ServedResponder>((resolve) => {
    resolveServed = resolve;
  });
  const answer = (record: Uint8Array, early: boolean) => {
    let accepted: MeshAcceptedInitiator | undefined;
    let ticket: Uint8Array | undefined;
    const input = {
      staticKey: options.staticKey,
      crypto: options.crypto ?? testMeshCrypto,
      first: record,
      features: options.features,
    };
    try {
      // This responder takes any ticket an early message carries, recording it.
      accepted = early
        ? acceptMeshEarlyFirstMessage({
            ...input,
            admits: (carried) => (ticket = carried) !== undefined,
          })
        : acceptMeshInitiator(input);
    } catch {
      transport.reset("violation");
      return false;
    }
    if (accepted === undefined) return false;
    // The responder's reply is typed for a socket; a copy gives the transport its own buffer.
    void transport.write(new Uint8Array(accepted.reply));
    const channel: MeshChannel = createMeshChannel({
      transport: accepted.transport,
      role: "responder",
      features: accepted.features,
      write: (bytes) => void transport.write(bytes),
      accept: (streamId, kind, head) => {
        // Read and refused, as the route does with an initiator's announcement.
        if (kind === "control") {
          notices.push(new TextDecoder().decode(head));
          return undefined;
        }
        return options.accept === undefined ? silent : options.accept(streamId, kind);
      },
      onClose: (violation) => closes.push(violation),
    });
    served = {
      channel,
      noise: accepted.transport,
      ticket,
      notices,
      raw: (frame) =>
        void transport.write(meshRecord(accepted.transport.encrypt(encodeMeshFrame(frame)))),
    };
    options.afterHandshake?.(served);
    resolveServed(served);
    return true;
  };
  const notices: Array<string> = [];
  if (options.early === undefined) void transport.write(options.certificate);
  else answer(options.early, true);
  const pump = async () => {
    while (true) {
      let chunk: Uint8Array | undefined;
      try {
        chunk = await transport.read();
      } catch {
        return;
      }
      if (chunk === undefined) return served?.channel.close();
      for (const record of records.push(chunk)) {
        if (served !== undefined) {
          served.channel.receive(record);
          continue;
        }
        firsts.push(record);
        if (options.forgeReply === true) {
          void transport.write(meshRecord(new Uint8Array(32 + 16 + 4).fill(7)));
          continue;
        }
        if (!answer(record, false)) return;
      }
    }
  };
  void pump();
  return { ready, firsts, closes };
}

export interface ServedResponder {
  readonly channel: MeshChannel;
  readonly noise: NoiseTransport;
  /** The ticket the initiator presented in its first message, if any. */
  readonly ticket: Uint8Array | undefined;
  /** What the initiator said on control streams, its `resume` announcement among them. */
  readonly notices: ReadonlyArray<string>;
  /** Sends `frame` as the next transport record, whatever the channel would allow. */
  readonly raw: (frame: MeshFrame) => void;
}

/** A pinned identity, its responder's static key and a certificate binding them. */
export function pinnedResponder(notAfter = NOW + 60) {
  const identity = generateMeshIdentityKeyPair();
  const staticKey = generateNoiseKeyPair();
  return {
    identity,
    staticKey,
    certificate: certificateRecordFor({
      identityPrivateKey: identity.privateKey,
      staticPublicKey: staticKey.publicKey,
      notAfter,
    }),
  };
}

const encoder = new TextEncoder();

/** What the hooks heard, and an `every` whose ticks the test runs by hand. */
export function initiatorHooks() {
  const heard = {
    drains: 0,
    tickets: [] as Array<Uint8Array>,
    resumptions: [] as Array<MeshResumption>,
    missed: 0,
    closes: [] as Array<unknown>,
    timers: [] as Array<{ readonly ms: number; readonly tick: () => void; stopped: boolean }>,
  };
  let ticketHeard: () => void = () => {};
  const ticket = new Promise<void>((resolve) => {
    ticketHeard = resolve;
  });
  let closeHeard: () => void = () => {};
  const closed = new Promise<void>((resolve) => {
    closeHeard = resolve;
  });
  const options = {
    every: (ms: number, tick: () => void) => {
      const timer = { ms, tick, stopped: false };
      heard.timers.push(timer);
      return () => {
        timer.stopped = true;
      };
    },
    onDrain: () => {
      heard.drains += 1;
    },
    onTicket: (issued: MeshResumption) => {
      heard.tickets.push(issued.ticket);
      heard.resumptions.push(issued);
      ticketHeard();
    },
    onMissed: () => {
      heard.missed += 1;
    },
    onClose: (_channel: MeshChannel, violation: unknown) => {
      heard.closes.push(violation);
      closeHeard();
    },
  } satisfies Partial<MeshInitiatorOptions>;
  return { heard, options, ticket, closed };
}

/** Opens an initiator over `transport` with hand-driven hooks and seeded randomness. */
export function openInitiator(
  transport: MeshRecordTransport,
  identityPublicKey: Uint8Array,
  extra: Partial<MeshInitiatorOptions> & {
    readonly hooks?: ReturnType<typeof initiatorHooks>;
  } = {},
) {
  const { hooks: given, ...overrides } = extra;
  const heard = given ?? initiatorHooks();
  return {
    heard,
    opening: openMeshInitiator({
      transport,
      identityPublicKey,
      environmentId,
      nowSeconds: NOW,
      crypto: seededRandom().crypto,
      ...heard.options,
      ...overrides,
    }),
  };
}

/** The failure an opening rejected with. */
export const failureOf = async (promise: Promise<unknown>) => {
  try {
    await promise;
  } catch (error) {
    if (isMeshInitiatorError(error)) return error.failure;
    throw error;
  }
  throw new Error("expected the initiator to fail");
};

/** Sends a ticket notice from the responder. */
/** A ticket of the size a first message carries, as the responder's notice spells it. */
export const TEST_TICKET = new Uint8Array(MESH_TICKET_BYTES).fill(7);
/** The responder's notice for `TEST_TICKET`, with `pinned`'s certificate as it sends it. */
export const testTicketNotice = (pinned: { readonly certificate: Uint8Array }) =>
  `ticket ${Base64Url.encode(TEST_TICKET)} ${Base64Url.encode(pinned.certificate.subarray(2))}`;

export const ticketNotice =
  (pinned: { readonly certificate: Uint8Array }) => (served: ServedResponder) =>
    served.channel.open("control", encoder.encode(testTicketNotice(pinned)), {
      data: () => {},
      end: () => {},
      reset: () => {},
      credit: () => {},
    });

/**
 * Both ends of an NK handshake done at once, in memory, with the responder offering `offered`: the transports and the features each side agreed. For tests that drive two channels by hand; the only initiator production code has is `openMeshInitiator`.
 */
export function meshHandshakePair(offered: number, staticKey = generateNoiseKeyPair()) {
  const initiator = createNkInitiatorWith({
    responderStaticPublicKey: staticKey.publicKey,
    ephemeralPrivateKey: generateNoiseKeyPair().privateKey,
  });
  const accepted = acceptMeshInitiator({
    staticKey,
    crypto: testMeshCrypto,
    first: initiator.writeFirst(),
    features: offered,
  });
  const [reply] = createMeshRecordReader().push(accepted.reply);
  if (reply === undefined) throw new Error("the reply is one record");
  const established = initiator.readSecond(reply);
  return {
    initiator: {
      transport: established.transport,
      features: decodeMeshFeatures(established.payload),
    },
    responder: { transport: accepted.transport, features: accepted.features },
  };
}
