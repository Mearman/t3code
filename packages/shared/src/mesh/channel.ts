import * as Schema from "effect/Schema";

import type { MeshCrypto } from "./crypto.ts";
import { MeshProtocolError } from "./errors.ts";
import { createMeshKeepalive } from "./keepalive.ts";
import type { MeshStaticKeyCertificate } from "./identity.ts";
import {
  createMeshMux,
  MESH_MAX_STREAMS,
  type MeshMuxEvent,
  type MeshResetCode,
  type MeshStreamKind,
} from "./mux.ts";
import {
  createNkResponderWith,
  NOISE_KEY_BYTES,
  NOISE_MAX_MESSAGE_BYTES,
  NOISE_TAG_BYTES,
  type NoiseKeyPair,
  type NoiseTransport,
} from "./noise.ts";

// Records frame the channel as Noise frames TCP (noiseprotocol.org/noise.html, section 13). Order:
// certificate JSON, the two NK handshake messages, then transport messages of one frame.

const RECORD_HEADER_BYTES = 2;
/** A record's length prefix, before its contents. */
export const MESH_RECORD_HEADER_BYTES = RECORD_HEADER_BYTES;
/** One whole record on the wire: its length header and the largest Noise message. */
export const MESH_MAX_RECORD_BYTES = RECORD_HEADER_BYTES + NOISE_MAX_MESSAGE_BYTES;
/** A certificate is a few hundred bytes; anything longer is refused unread. */
export const MESH_CERTIFICATE_MAX_BYTES = 1024;
/** The first NK message is an ephemeral key and an empty payload's tag. */
const MESH_HANDSHAKE_MESSAGE_BYTES = 48;
/**
 * A resumption ticket's size. One rides in the first NK message's payload, encrypted to the
 * responder's certified static key, so only that identity's responder can read it.
 */
export const MESH_TICKET_BYTES = 32;

/**
 * Whether an initiator's first handshake message carries a ticket, from its size alone, so a
 * responder decides what it may cost before any key agreement. Throws `MeshProtocolError` for any
 * size but an empty payload's or a ticket's.
 */
function meshFirstMessageCarriesTicket(first: Uint8Array): boolean {
  if (first.length === MESH_HANDSHAKE_MESSAGE_BYTES) return false;
  if (first.length === MESH_HANDSHAKE_MESSAGE_BYTES + MESH_TICKET_BYTES) return true;
  throw new MeshProtocolError({
    reason:
      first.length < MESH_HANDSHAKE_MESSAGE_BYTES ? "message_too_short" : "unexpected_payload",
    detail: "The first NK message is an ephemeral key and an empty payload or a ticket.",
  });
}

/** The responder's first record: its static key certificate as JSON. */
export function meshCertificateRecord(
  certificate: MeshStaticKeyCertificate,
): Uint8Array<ArrayBuffer> {
  return meshRecord(new TextEncoder().encode(JSON.stringify(certificate)));
}

/** One record holding `message`, which must fit a Noise message. */
export function meshRecord(message: Uint8Array): Uint8Array<ArrayBuffer> {
  if (message.length > NOISE_MAX_MESSAGE_BYTES) {
    throw new MeshProtocolError({
      reason: "payload_too_large",
      detail: "A record holds at most 65535 bytes.",
    });
  }
  const out = new Uint8Array(RECORD_HEADER_BYTES + message.length);
  new DataView(out.buffer).setUint16(0, message.length);
  out.set(message, RECORD_HEADER_BYTES);
  return out;
}

/**
 * Splits a byte stream into records. It holds at most one partial record, and each byte received
 * is copied at most once into it, so however a peer splits its bytes the work stays linear.
 */
export function createMeshRecordReader() {
  const header = new Uint8Array(RECORD_HEADER_BYTES);
  let headerFilled = 0;
  let partial: { readonly bytes: Uint8Array; filled: number } | undefined;
  return {
    /** The records completed by `chunk`, in order. */
    push(chunk: Uint8Array): Array<Uint8Array> {
      const records: Array<Uint8Array> = [];
      let offset = 0;
      while (offset < chunk.length) {
        if (partial === undefined) {
          if (headerFilled === 0 && chunk.length - offset >= RECORD_HEADER_BYTES) {
            const length = new DataView(chunk.buffer, chunk.byteOffset + offset).getUint16(0);
            offset += RECORD_HEADER_BYTES;
            // A whole record in this chunk is cut out once; a split one is gathered below.
            if (chunk.length - offset >= length) {
              records.push(chunk.slice(offset, offset + length));
              offset += length;
              continue;
            }
            partial = { bytes: new Uint8Array(length), filled: 0 };
          } else {
            header.set(chunk.subarray(offset, offset + 1), headerFilled);
            headerFilled += 1;
            offset += 1;
            if (headerFilled < RECORD_HEADER_BYTES) continue;
            headerFilled = 0;
            partial = {
              bytes: new Uint8Array(new DataView(header.buffer).getUint16(0)),
              filled: 0,
            };
          }
        }
        const take = Math.min(partial.bytes.length - partial.filled, chunk.length - offset);
        partial.bytes.set(chunk.subarray(offset, offset + take), partial.filled);
        partial.filled += take;
        offset += take;
        if (partial.filled === partial.bytes.length) {
          records.push(partial.bytes);
          partial = undefined;
        }
      }
      return records;
    },
  };
}

/**
 * Features the responder offers, as bits in its handshake reply's payload. That payload is
 * encrypted and in the handshake hash, so a party in between can neither read nor strip it.
 * A reply without the four bytes is refused; unknown bits are ignored.
 */
export const MESH_FEATURE_KEEPALIVE = 1;
/** The responder hands `ws` streams to its listener (`meshListenerStreamKinds` in `streamKinds.ts`). */
export const MESH_FEATURE_WS_STREAMS = 2;
/**
 * The responder issues resumption tickets and answers an early first message (`resumption.ts`).
 * It sends a ticket only on a channel whose initiator announced it can resume, which an initiator
 * does only when this bit is agreed, so no ticket goes to a build that would send it in clear.
 */
export const MESH_FEATURE_RESUME = 4;
/** Every feature this build can use: add each new feature's bit here. */
export const MESH_SUPPORTED_FEATURES = [
  MESH_FEATURE_KEEPALIVE,
  MESH_FEATURE_WS_STREAMS,
  MESH_FEATURE_RESUME,
].reduce((all, bit) => all | bit, 0);
const FEATURE_BYTES = 4;
/**
 * The responder's handshake reply as a record's contents: its ephemeral key, the feature list and
 * the tag. An initiator that resumed tells this from a certificate by its size alone, so a reply
 * that grows must stay shorter than every certificate, which carries a signature of its own size.
 */
export const MESH_REPLY_BYTES = NOISE_KEY_BYTES + FEATURE_BYTES + NOISE_TAG_BYTES;

function encodeFeatures(features: number): Uint8Array {
  const out = new Uint8Array(FEATURE_BYTES);
  new DataView(out.buffer).setUint32(0, features);
  return out;
}

function decodeFeatures(payload: Uint8Array): number {
  if (payload.length < FEATURE_BYTES) {
    throw new MeshProtocolError({
      reason: "unexpected_payload",
      detail: "The handshake reply carries no feature list.",
    });
  }
  return new DataView(payload.buffer, payload.byteOffset).getUint32(0) & MESH_SUPPORTED_FEATURES;
}

const utf8 = new TextDecoder("utf-8", { fatal: true });

function parseCertificate(record: Uint8Array): unknown {
  if (record.length > MESH_CERTIFICATE_MAX_BYTES) {
    return undefined;
  }
  try {
    return JSON.parse(utf8.decode(record));
  } catch {
    return undefined;
  }
}

// A source that fails, or gives other than the bytes asked for, is this side's fault: the handshake is refused without touching the initiator's bytes.
function drawResponderKey(crypto: MeshCrypto): Uint8Array {
  let bytes: Uint8Array;
  try {
    bytes = crypto.randomBytes(NOISE_KEY_BYTES);
  } catch (cause) {
    throw new MeshProtocolError({
      reason: "invalid_input",
      detail: `The random-bytes function threw: ${cause instanceof Error ? cause.message : String(cause)}`,
    });
  }
  // The type promises bytes, but a JavaScript caller can hand back anything.
  if (!(bytes instanceof Uint8Array) || bytes.length !== NOISE_KEY_BYTES) {
    throw new MeshProtocolError({
      reason: "invalid_input",
      detail: `The random-bytes function gave other than ${NOISE_KEY_BYTES} bytes.`,
    });
  }
  return bytes;
}

const isMeshProtocolError = Schema.is(MeshProtocolError);

/**
 * Whether `error`, thrown while reading what a peer sent, is that peer's violation (a message that
 * does not decrypt or has the wrong shape) rather than a fault on this side, such as the crypto
 * provider or the random draw failing.
 */
export function isMeshPeerViolation(error: unknown): boolean {
  return isMeshProtocolError(error) && error.channelFatal;
}

/** A responder's answer to an initiator's first handshake message. */
export interface MeshAcceptedInitiator {
  readonly reply: Uint8Array;
  readonly transport: NoiseTransport;
  readonly features: number;
}

interface AcceptInput {
  /** The responder's static key pair, derived once when the key was made. */
  readonly staticKey: NoiseKeyPair;
  readonly first: Uint8Array;
  /** What this responder offers; the reply carries it. */
  readonly features: number;
  /** Every primitive and the random bytes the responder's ephemeral key is drawn from. */
  readonly crypto: MeshCrypto;
}

/** Reads the first message (one X25519 agreement); `answer` then writes the reply. */
function readFirst(input: AcceptInput) {
  const responder = createNkResponderWith({
    staticKey: input.staticKey,
    ephemeralPrivateKey: drawResponderKey(input.crypto),
    primitives: input.crypto,
  });
  const payload = responder.readFirst(input.first);
  return {
    payload,
    answer: (): MeshAcceptedInitiator => {
      const features = input.features & MESH_SUPPORTED_FEATURES;
      const { message, transport } = responder.writeSecond(encodeFeatures(features));
      return { reply: meshRecord(message), transport, features };
    },
  };
}

/**
 * Answers an initiator's first handshake message, read after the responder's certificate, which carries an empty payload. Its size is checked before any key agreement, so a message of the wrong shape costs nothing, and only then is the responder's ephemeral key drawn. Throws `MeshProtocolError`: a peer violation on a bad message or one carrying a ticket, `invalid_input` when the random-bytes function fails or gives other than a key's bytes.
 */
export function acceptMeshInitiator(input: AcceptInput): MeshAcceptedInitiator {
  if (meshFirstMessageCarriesTicket(input.first)) {
    throw new MeshProtocolError({
      reason: "unexpected_payload",
      detail: "The first NK message after a certificate is an ephemeral key and an empty payload.",
    });
  }
  return readFirst(input).answer();
}

/**
 * Answers an early first message, read at the upgrade, only if `admits` takes the ticket it carries: `admits` runs once the message has decrypted, and the reply is written only after it returns true, so a message it turns away costs one X25519 agreement, one ChaCha20-Poly1305 open of the ticket and the random draw of a key never used. Undefined when `admits` refuses the ticket. Throws `MeshProtocolError` as `acceptMeshInitiator` does, and for a message carrying no ticket.
 */
export function acceptMeshEarlyFirstMessage(
  input: AcceptInput & { readonly admits: (ticket: Uint8Array) => boolean },
): MeshAcceptedInitiator | undefined {
  if (!meshFirstMessageCarriesTicket(input.first)) {
    throw new MeshProtocolError({
      reason: "unexpected_payload",
      detail: "An early first message carries a ticket.",
    });
  }
  const read = readFirst(input);
  return input.admits(read.payload) ? read.answer() : undefined;
}

/** What a stream's owner hears from the other side. */
export interface MeshChannelStreamHandlers {
  data(data: Uint8Array): void;
  end(): void;
  reset(code: MeshResetCode): void;
  /** The stream gained send credit. */
  credit(): void;
}

/**
 * Streams a peer may open that this side refuses, over the channel's life, before the channel
 * closes. The responder's notices (a drain, a ticket) are refused once read and are a handful.
 */
export const MESH_MAX_REFUSED_STREAMS = 16;

/** What a record or a write was: a keepalive, or anything a stream carried. */
export type MeshRecordKind = "keepalive" | "traffic";

export interface MeshChannel {
  /**
   * One record from the wire, after the handshake, and what it was; a violation closes the
   * channel. A keepalive is never activity, so it cannot keep an idle channel open.
   */
  receive(record: Uint8Array): MeshRecordKind;
  /** Sends a keepalive carrying `data` now, outside the regular check. */
  ping(data: Uint8Array): void;
  /**
   * Runs one keepalive check, once per `MESH_KEEPALIVE_INTERVAL_MS`: a PING if the route has been
   * quiet, `onMissed` and a close once too many go unanswered. Does nothing on a responder.
   */
  keepaliveTick(): void;
  /** Opens a stream; throws `channel_closed` at once, writing nothing, once the channel has closed or retired. */
  open(kind: MeshStreamKind, head: Uint8Array, handlers: MeshChannelStreamHandlers): number;
  /** Sends at most the stream's credit; see `MeshMux.send`. */
  send(streamId: number, data: Uint8Array): void;
  end(streamId: number): void;
  reset(streamId: number, code: MeshResetCode): void;
  consume(streamId: number, bytes: number): void;
  credit(streamId: number): number;
  /**
   * Takes no new streams from the peer from now on. Each is refused without `accept` and without
   * counting towards `MESH_MAX_REFUSED_STREAMS`: the peer may have sent it before it heard why.
   */
  drain(): void;
  close(): void;
  readonly closed: boolean;
  /** Streams open in either direction. */
  readonly streams: number;
  /** Open, with as many streams of this side's own as the cap allows each side, so `open` would be refused here (`stream_limit`) before anything is sent. The peer's streams count against its own cap, not this one. */
  readonly full: boolean;
  /** Whether `retire` has run: this side opens no new stream here, though the streams it has go on. */
  readonly retired: boolean;
  /** Opens no new stream from now on, as after the responder's drain notice, and wakes every `whenStreamFreed` waiter so it moves to a fresh channel. The channel closes itself once it holds no stream, at once if it holds none now. */
  retire(): void;
  /**
   * Resolves when one of this side's streams goes (all of them do when it closes), when the channel retires, when `wakeStreamWaiters` runs, or once `signal` aborts (at once if it already has, or the channel has closed or retired), leaving nothing behind on the signal or the channel. Others woken with the caller may take the room first, so the caller checks `full` again and opens in the same turn.
   */
  whenStreamFreed(signal?: AbortSignal): Promise<void>;
  /** Wakes every `whenStreamFreed` waiter. */
  wakeStreamWaiters(): void;
}

/**
 * Streams over an established channel. `write` gets framed records for the wire; `accept` decides
 * each stream the peer opens, and a stream it declines is refused. `onClose` runs once, with the
 * violation that closed the channel or nothing when `close` was called.
 */
export function createMeshChannel(options: {
  readonly transport: NoiseTransport;
  readonly role: "initiator" | "responder";
  readonly write: (record: Uint8Array<ArrayBuffer>, kind: MeshRecordKind) => void;
  /** The features the handshake settled; a feature not in it is never used, either way. */
  readonly features: number;
  /**
   * An initiator's route missed its keepalives (see `keepalive.ts`); the channel closes right
   * after. Never called on a responder, or when keepalives were not agreed.
   */
  readonly onMissed?: () => void;
  readonly accept?: (
    streamId: number,
    kind: MeshStreamKind,
    head: Uint8Array,
  ) => MeshChannelStreamHandlers | undefined;
  readonly onClose: (violation: unknown) => void;
}): MeshChannel {
  const { transport } = options;
  const handlers = new Map<number, MeshChannelStreamHandlers>();
  let closed = false;
  const keepalives = (options.features & MESH_FEATURE_KEEPALIVE) !== 0;
  let refused = 0;
  let draining = false;
  // Only an initiator checks its route, and only when the responder offered keepalives.
  const liveness =
    options.role === "initiator" && keepalives
      ? createMeshKeepalive({
          ping: (payload) => keepalive(() => mux.ping(payload)),
          onMissed: () => {
            options.onMissed?.();
            close(undefined);
          },
        })
      : undefined;
  // Set while the mux writes a keepalive, so the write is labelled as one.
  let writingKeepalive = false;
  const mux = createMeshMux({
    role: options.role,
    write: (frame) => {
      if (!closed) {
        options.write(
          meshRecord(transport.encrypt(frame)),
          writingKeepalive ? "keepalive" : "traffic",
        );
      }
    },
  });
  const keepalive = (write: () => void) => {
    writingKeepalive = true;
    try {
      write();
    } finally {
      writingKeepalive = false;
    }
  };
  // This side's own open streams, the count the cap limits and `full` reads.
  const ownStreams = new Set<number>();
  let retired = false;
  // Whatever waits for room, woken each time one of this side's streams goes.
  const roomWaiters = new Set<() => void>();
  const wakeStreamWaiters = () => {
    const waiters = [...roomWaiters];
    roomWaiters.clear();
    for (const resume of waiters) resume();
  };
  const forgetStream = (streamId: number) => {
    handlers.delete(streamId);
    if (ownStreams.delete(streamId)) wakeStreamWaiters();
    closeIfRetiredAndEmpty();
  };
  // A retired channel carries only the streams it had, so it ends with the last of them.
  const closeIfRetiredAndEmpty = () => {
    if (retired && handlers.size === 0) close(undefined);
  };
  // A stream both sides have ended no longer holds its slot in the mux, so it goes here too.
  const forgetIfDone = (streamId: number) => {
    if (!mux.isOpen(streamId)) forgetStream(streamId);
  };
  const close = (violation: unknown) => {
    if (closed) return;
    closed = true;
    const open = [...handlers.values()];
    handlers.clear();
    ownStreams.clear();
    for (const stream of open) stream.reset("internal");
    wakeStreamWaiters();
    options.onClose(violation);
  };
  const dispatch = (record: Uint8Array): MeshRecordKind => {
    const event = mux.receive(transport.decrypt(record));
    // Every record that authenticated and is not a keepalive shows the route is alive, however
    // slow, even one the mux drops, such as late data for a stream this side already reset.
    if (event === undefined || (event.type !== "ping" && event.type !== "pong")) {
      liveness?.traffic();
    }
    if (event === undefined) return "traffic";
    if (event.type === "ping") {
      // Only an initiator pings, and only when the responder offered keepalives.
      if (options.role === "initiator" || !keepalives) {
        throw new MeshProtocolError({
          reason: "malformed_frame",
          detail: "A keepalive this channel did not agree on.",
        });
      }
      keepalive(() => mux.pong(event.data));
      return "keepalive";
    }
    if (event.type === "pong") {
      if (liveness === undefined) {
        throw new MeshProtocolError({
          reason: "malformed_frame",
          detail: "A keepalive answer this channel did not ask for.",
        });
      }
      liveness.pong(event.data);
      return "keepalive";
    }
    dispatchStream(event);
    return "traffic";
  };
  const dispatchStream = (event: Exclude<MeshMuxEvent, { type: "ping" | "pong" }>) => {
    if (event.type === "open") {
      if (draining) {
        mux.reset(event.streamId, "refused");
        return;
      }
      const accepted = options.accept?.(event.streamId, event.kind, event.head);
      if (accepted !== undefined) {
        handlers.set(event.streamId, accepted);
        return;
      }
      // Each refusal is a reply this side must write, so a peer cannot have it write without end.
      refused += 1;
      if (refused > MESH_MAX_REFUSED_STREAMS) {
        throw new MeshProtocolError({
          reason: "stream_state",
          detail: "The peer opened too many streams this side refused.",
        });
      }
      mux.reset(event.streamId, "refused");
      return;
    }
    const stream = handlers.get(event.streamId);
    if (stream === undefined) return;
    switch (event.type) {
      case "data":
        return stream.data(event.data);
      case "end":
        forgetIfDone(event.streamId);
        return stream.end();
      case "reset":
        forgetStream(event.streamId);
        return stream.reset(event.code);
      case "credit":
        return stream.credit();
    }
  };
  return {
    get closed() {
      return closed;
    },
    get full() {
      return !closed && ownStreams.size >= MESH_MAX_STREAMS;
    },
    get retired() {
      return retired;
    },
    retire() {
      retired = true;
      wakeStreamWaiters();
      closeIfRetiredAndEmpty();
    },
    whenStreamFreed: (signal) =>
      new Promise<void>((resolve) => {
        if (signal?.aborted === true || closed || retired) return resolve();
        const resume = () => {
          roomWaiters.delete(resume);
          signal?.removeEventListener("abort", resume);
          resolve();
        };
        roomWaiters.add(resume);
        signal?.addEventListener("abort", resume, { once: true });
      }),
    wakeStreamWaiters,
    get streams() {
      return handlers.size;
    },
    receive(record) {
      if (closed) return "traffic";
      try {
        return dispatch(record);
      } catch (violation) {
        close(violation);
        return "traffic";
      }
    },
    ping(data) {
      if (liveness === undefined) {
        throw new MeshProtocolError({
          reason: "invalid_input",
          detail: "Only an initiator pings, and only when the responder offered keepalives.",
        });
      }
      if (!closed) keepalive(() => mux.ping(data));
    },
    drain() {
      draining = true;
    },
    keepaliveTick() {
      if (!closed) liveness?.tick();
    },
    open(kind, head, streamHandlers) {
      if (closed || retired) {
        throw new MeshProtocolError({
          reason: "channel_closed",
          detail: closed
            ? "The channel is closed; a new stream needs a fresh channel."
            : "The channel takes no new streams; a new stream needs a fresh channel.",
        });
      }
      const streamId = mux.open(kind, head);
      handlers.set(streamId, streamHandlers);
      ownStreams.add(streamId);
      return streamId;
    },
    send: (streamId, data) => mux.send(streamId, data),
    end(streamId) {
      mux.end(streamId);
      forgetIfDone(streamId);
    },
    reset(streamId, code) {
      forgetStream(streamId);
      if (!closed) mux.reset(streamId, code);
    },
    consume: (streamId, bytes) => mux.consume(streamId, bytes),
    credit: (streamId) => (closed ? 0 : mux.credit(streamId)),
    close: () => close(undefined),
  };
}

/** What the shared initiator (`initiator.ts`) builds its handshake from. */
export { decodeFeatures as decodeMeshFeatures, parseCertificate as parseMeshCertificate };
