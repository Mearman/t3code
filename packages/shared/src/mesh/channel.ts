import type { EnvironmentId } from "@t3tools/contracts";

import { MeshProtocolError } from "./errors.ts";
import { type MeshStaticKeyCertificate, verifyMeshStaticKeyCertificate } from "./identity.ts";
import {
  createMeshMux,
  type MeshMuxEvent,
  type MeshResetCode,
  type MeshStreamKind,
} from "./mux.ts";
import {
  createNkInitiator,
  createNkResponder,
  NOISE_MAX_MESSAGE_BYTES,
  type NoiseTransport,
} from "./noise.ts";

// Records frame the channel as Noise frames TCP (noiseprotocol.org/noise.html, section 13). Order:
// certificate JSON, the two NK handshake messages, then transport messages of one frame.

const RECORD_HEADER_BYTES = 2;
/** A certificate is a few hundred bytes; anything longer is refused unread. */
export const MESH_CERTIFICATE_MAX_BYTES = 1024;
/** Both NK handshake messages carry an ephemeral key and an empty payload's tag. */
const MESH_HANDSHAKE_MESSAGE_BYTES = 48;
const DEFAULT_MAX_STREAMS = 32;

/** The responder's first record: its static key certificate as JSON. */
export function meshCertificateRecord(certificate: MeshStaticKeyCertificate): Uint8Array {
  return meshRecord(new TextEncoder().encode(JSON.stringify(certificate)));
}

/** One record holding `message`, which must fit a Noise message. */
export function meshRecord(message: Uint8Array): Uint8Array {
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

export type MeshInitiatorStart =
  | {
      readonly ok: true;
      /** The first handshake message, framed. */
      readonly first: Uint8Array;
      /** Reads the responder's reply; throws `MeshProtocolError` when it does not authenticate. */
      readonly finish: (second: Uint8Array) => NoiseTransport;
    }
  | {
      readonly ok: false;
      readonly reason:
        | "malformed"
        | "environment_mismatch"
        | "expired"
        | "invalid_signature"
        | "invalid_input";
    };

const utf8 = new TextDecoder("utf-8", { fatal: true });

function parseCertificate(record: Uint8Array): unknown {
  if (record.length > MESH_CERTIFICATE_MAX_BYTES) return undefined;
  try {
    return JSON.parse(utf8.decode(record));
  } catch {
    return undefined;
  }
}

/**
 * Starts the channel towards the environment whose identity key is pinned here. The responder's
 * first record is its certificate; only a static key that the pinned identity key certified for
 * that environment is used, so a server that copied the public key, the certificate or the
 * announcement cannot complete the handshake, and a relay sees only ciphertext.
 */
export function startMeshInitiator(input: {
  readonly certificateRecord: Uint8Array;
  readonly identityPublicKey: Uint8Array;
  readonly environmentId: EnvironmentId;
  readonly nowSeconds: number;
}): MeshInitiatorStart {
  const verified = verifyMeshStaticKeyCertificate(parseCertificate(input.certificateRecord), {
    identityPublicKey: input.identityPublicKey,
    environmentId: input.environmentId,
    nowSeconds: input.nowSeconds,
  });
  if (!verified.ok) return verified;
  const initiator = createNkInitiator({ responderStaticPublicKey: verified.staticPublicKey });
  return {
    ok: true,
    first: meshRecord(initiator.writeFirst()),
    finish: (second) => initiator.readSecond(second).transport,
  };
}

/**
 * Answers an initiator's first handshake message. Its size is checked before any key agreement, so
 * a message of the wrong shape costs nothing. Throws `MeshProtocolError` on a bad message.
 */
export function acceptMeshInitiator(input: {
  readonly staticPrivateKey: Uint8Array;
  readonly first: Uint8Array;
}): { readonly reply: Uint8Array; readonly transport: NoiseTransport } {
  if (input.first.length !== MESH_HANDSHAKE_MESSAGE_BYTES) {
    throw new MeshProtocolError({
      reason:
        input.first.length < MESH_HANDSHAKE_MESSAGE_BYTES
          ? "message_too_short"
          : "unexpected_payload",
      detail: "The first NK message is an ephemeral key and an empty payload.",
    });
  }
  const responder = createNkResponder({ staticPrivateKey: input.staticPrivateKey });
  responder.readFirst(input.first);
  const { message, transport } = responder.writeSecond();
  return { reply: meshRecord(message), transport };
}

/** What a stream's owner hears from the other side. */
export interface MeshChannelStreamHandlers {
  data(data: Uint8Array): void;
  end(): void;
  reset(code: MeshResetCode): void;
  /** The stream gained send credit. */
  credit(): void;
}

/** How often an initiator sends a keepalive on a channel it holds. */
export const MESH_KEEPALIVE_INTERVAL_MS = 15_000;
/** Keepalives left unanswered in a row before the initiator counts the route as failed. */
export const MESH_KEEPALIVE_MAX_MISSES = 3;

/** What a record or a write was: a keepalive, or anything a stream carried. */
export type MeshRecordKind = "keepalive" | "traffic";

export interface MeshChannel {
  /**
   * One record from the wire, after the handshake, and what it was; a violation closes the
   * channel. A keepalive is never activity, so it cannot keep an idle channel open.
   */
  receive(record: Uint8Array): MeshRecordKind;
  /** Sends a keepalive carrying `data`; its pong reaches `onPong`. */
  ping(data: Uint8Array): void;
  open(kind: MeshStreamKind, head: Uint8Array, handlers: MeshChannelStreamHandlers): number;
  /** Sends at most the stream's credit; see `MeshMux.send`. */
  send(streamId: number, data: Uint8Array): void;
  end(streamId: number): void;
  reset(streamId: number, code: MeshResetCode): void;
  consume(streamId: number, bytes: number): void;
  credit(streamId: number): number;
  close(): void;
  readonly closed: boolean;
  /** Streams open in either direction. */
  readonly streams: number;
}

/**
 * Streams over an established channel. `write` gets framed records for the wire; `accept` decides
 * each stream the peer opens, and a stream it declines is refused. `onClose` runs once, with the
 * violation that closed the channel or nothing when `close` was called.
 */
export function createMeshChannel(options: {
  readonly transport: NoiseTransport;
  readonly role: "initiator" | "responder";
  readonly write: (record: Uint8Array, kind: MeshRecordKind) => void;
  /** A pong to a keepalive this side sent, with its payload. */
  readonly onPong?: (data: Uint8Array) => void;
  readonly accept?: (
    streamId: number,
    kind: MeshStreamKind,
    head: Uint8Array,
  ) => MeshChannelStreamHandlers | undefined;
  readonly onClose: (violation: unknown) => void;
  readonly maxStreams?: number;
}): MeshChannel {
  const { transport } = options;
  const handlers = new Map<number, MeshChannelStreamHandlers>();
  let closed = false;
  // Set while the mux writes a keepalive, so the write is labelled as one.
  let writingKeepalive = false;
  const mux = createMeshMux({
    role: options.role,
    maxStreams: options.maxStreams ?? DEFAULT_MAX_STREAMS,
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
  const close = (violation: unknown) => {
    if (closed) return;
    closed = true;
    const open = [...handlers.values()];
    handlers.clear();
    for (const stream of open) stream.reset("internal");
    options.onClose(violation);
  };
  const dispatch = (record: Uint8Array): MeshRecordKind => {
    const event = mux.receive(transport.decrypt(record));
    if (event === undefined) return "traffic";
    if (event.type === "ping") {
      keepalive(() => mux.pong(event.data));
      return "keepalive";
    }
    if (event.type === "pong") {
      options.onPong?.(event.data);
      return "keepalive";
    }
    dispatchStream(event);
    return "traffic";
  };
  const dispatchStream = (event: Exclude<MeshMuxEvent, { type: "ping" | "pong" }>) => {
    if (event.type === "open") {
      const accepted = options.accept?.(event.streamId, event.kind, event.head);
      if (accepted === undefined) mux.reset(event.streamId, "refused");
      else handlers.set(event.streamId, accepted);
      return;
    }
    const stream = handlers.get(event.streamId);
    if (stream === undefined) return;
    switch (event.type) {
      case "data":
        return stream.data(event.data);
      case "end":
        return stream.end();
      case "reset":
        handlers.delete(event.streamId);
        return stream.reset(event.code);
      case "credit":
        return stream.credit();
    }
  };
  return {
    get closed() {
      return closed;
    },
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
      if (!closed) keepalive(() => mux.ping(data));
    },
    open(kind, head, streamHandlers) {
      const streamId = mux.open(kind, head);
      handlers.set(streamId, streamHandlers);
      return streamId;
    },
    send: (streamId, data) => mux.send(streamId, data),
    end: (streamId) => mux.end(streamId),
    reset(streamId, code) {
      handlers.delete(streamId);
      if (!closed) mux.reset(streamId, code);
    },
    consume: (streamId, bytes) => mux.consume(streamId, bytes),
    credit: (streamId) => (closed ? 0 : mux.credit(streamId)),
    close: () => close(undefined),
  };
}
