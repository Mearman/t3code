import type { EnvironmentId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

import {
  createMeshChannel,
  type MeshChannelStreamHandlers,
  createMeshRecordReader,
  decodeMeshFeatures,
  MESH_FEATURE_KEEPALIVE,
  type MeshChannel,
  meshRecord,
  parseMeshCertificate,
} from "./channel.ts";
import type { MeshCrypto } from "./crypto.ts";
import { MeshProtocolError } from "./errors.ts";
import { verifyMeshStaticKeyCertificate } from "./identity.ts";
import { MESH_KEEPALIVE_INTERVAL_MS } from "./keepalive.ts";
import { createNkInitiatorWith, type NkInitiator } from "./noise.ts";
import type { MeshRecordTransport } from "./transport.ts";

const MeshInitiatorFailure = Schema.Literals([
  /** The certificate is not the pinned identity's for this environment, or the reply did not authenticate. */
  "identity_refused",
  /** The pinned identity signed the certificate, and its `notAfter` has passed by this side's clock. */
  "certificate_expired",
  /** The reply authenticated as the certified key's, but its feature list is malformed. */
  "malformed_reply",
  /** The transport ended or failed before the handshake finished. */
  "closed",
  /** The random-bytes function threw, or gave other than the bytes asked for. */
  "random_failed",
  /** Something on this side threw during the handshake: a primitive, the timer or the transport. */
  "internal",
]);
export type MeshInitiatorFailure = typeof MeshInitiatorFailure.Type;

/** Why the initiator opened no channel. */
export class MeshInitiatorError extends Schema.TaggedError<MeshInitiatorError>()(
  "MeshInitiatorError",
  { failure: MeshInitiatorFailure, detail: Schema.String },
) {
  override get message(): string {
    return `${this.detail} (${this.failure})`;
  }
}

export const isMeshInitiatorError = Schema.is(MeshInitiatorError);

export interface MeshInitiatorOptions {
  readonly transport: MeshRecordTransport;
  /** The identity key pinned for the environment; only a static key it certified is used. */
  readonly identityPublicKey: Uint8Array;
  readonly environmentId: EnvironmentId;
  /** Whole Unix seconds, for the certificate's expiry. */
  readonly nowSeconds: number;
  /** Every primitive and every random byte the handshake uses. */
  readonly crypto: MeshCrypto;
  /** Runs `tick` every `ms` until the returned cancel runs; it paces keepalives. */
  readonly every: (ms: number, tick: () => void) => () => void;
  /** The responder takes no new streams on this channel: later requests need a fresh one. */
  readonly onDrain: () => void;
  /**
   * A ticket the responder issued on this channel, for the caller to present when it opens the next one. Presenting it belongs to whoever opens the transport while a ticket travels outside the channel (an upgrade header, a WebSocket subprotocol).
   */
  readonly onTicket: (ticket: string) => void;
  /** The route missed too many keepalives in a row; the channel closes right after. */
  readonly onMissed: () => void;
  /** Runs once when an established channel closes, with the violation that closed it, or nothing. */
  readonly onClose: (channel: MeshChannel, violation: unknown) => void;
  /**
   * For a channel kept for the responder to open streams in: each HTTP stream it opens, which is
   * refused when this returns nothing. Absent, every stream the responder opens is refused.
   */
  readonly accept?: (
    streamId: number,
    channel: MeshChannel,
  ) => MeshChannelStreamHandlers | undefined;
  /**
   * A statement naming this side, sent once the channel is open as the head of a `control` stream,
   * bound to the channel by its handshake hash. `answered` hears whether the responder took it:
   * the one taken byte then END, or else a reset (which also comes when a taken channel closes).
   */
  readonly hello?: {
    readonly statement: (handshakeHash: Uint8Array) => Uint8Array;
    readonly answered: (taken: boolean) => void;
  };
}

/** What a responder that takes a kept channel answers on the hello's stream. */
const TAKEN = 1;

// Each hook runs in its own microtask, so one that throws can neither be read as the responder's violation nor stop the channel's own bookkeeping; its error surfaces as the caller's, as a throwing event listener's does.
const callHook = (hook: () => void) => queueMicrotask(hook);

const isMeshProtocolError = Schema.is(MeshProtocolError);
/** A protocol error the peer's bytes caused, as against a failure on this side. */
const isPeerViolation = (error: unknown) => isMeshProtocolError(error) && error.channelFatal;

const describeError = (cause: unknown) => (cause instanceof Error ? cause.message : String(cause));

const KEY_BYTES = 32;
const TICKET_NOTICE = "ticket ";
const decoder = new TextDecoder();

function drawEphemeralKey(crypto: MeshCrypto): Uint8Array | MeshInitiatorError {
  let bytes: Uint8Array;
  try {
    bytes = crypto.randomBytes(KEY_BYTES);
  } catch (cause) {
    return new MeshInitiatorError({
      failure: "random_failed",
      detail: `The random-bytes function threw: ${describeError(cause)}`,
    });
  }
  // The type promises bytes, but a JavaScript caller can hand back anything.
  if (!(bytes instanceof Uint8Array)) {
    return new MeshInitiatorError({
      failure: "random_failed",
      detail: "The random-bytes function gave something other than a Uint8Array.",
    });
  }
  if (bytes.length !== KEY_BYTES) {
    return new MeshInitiatorError({
      failure: "random_failed",
      detail: `The random-bytes function gave ${bytes.length} bytes for ${KEY_BYTES}.`,
    });
  }
  return bytes;
}

type Phase =
  | { readonly step: "certificate" }
  | { readonly step: "reply"; readonly nk: NkInitiator }
  | { readonly step: "open"; readonly channel: MeshChannel }
  | { readonly step: "done" };

/**
 * Opens the mesh channel as its initiator over any transport. It reads the responder's certificate and uses only a static key the pinned identity certified for the environment; until that verifies, it writes nothing, and then only the first handshake message. A certificate whose signature does not verify is `identity_refused` whatever its dates, so only the identity's own certificate can be `certificate_expired`. Features are what the encrypted reply offered; keepalives run only when offered. Every stream the responder opens is refused once read, except the HTTP streams `accept` takes on a channel kept for them, and `drain` and `ticket` notices reach the caller; a `hello` goes out once the channel is open. Resolves with the channel, or rejects with `MeshInitiatorError` after resetting the transport: until the channel is handed over, anything on this side that throws (a primitive, the timer, the transport, an unusable pinned key or clock reading) is `internal`. Hooks run in their own microtasks, so a hook that throws is the caller's error and never the responder's violation; that error, like one a caller's transport throws after the hand-over, is thrown from its microtask, which in Node is an uncaught exception that ends the process unless the caller handles `uncaughtException`.
 */
export function openMeshInitiator(options: MeshInitiatorOptions): Promise<MeshChannel> {
  const { transport } = options;
  const records = createMeshRecordReader();
  return new Promise<MeshChannel>((resolve, reject) => {
    let phase: Phase = { step: "certificate" };
    // A function, not a test of `phase` inline: the hooks below change it, which narrowing cannot see.
    const finished = () => phase.step === "done";
    let settled = false;
    let stopKeepalive: (() => void) | undefined;

    const refuse = (error: MeshInitiatorError, reason?: "violation") => {
      phase = { step: "done" };
      settled = true;
      reject(error);
      transport.reset(reason);
    };

    // Anything that throws outside the channel's own handling ends here. Before the channel is handed over it fails the opening; after, only a caller's transport can throw, and its error is the caller's, thrown from a microtask (in Node, an uncaught exception that ends the process unless handled). The keepalive starts only in the step that hands the channel over, so nothing here has one to stop.
    const fault = (cause: unknown) => {
      if (settled)
        return callHook(() => {
          throw cause;
        });
      phase = { step: "done" };
      settled = true;
      reject(
        isMeshInitiatorError(cause)
          ? cause
          : new MeshInitiatorError({
              failure: "internal",
              detail: `The handshake failed on this side: ${describeError(cause)}`,
            }),
      );
      try {
        transport.reset();
      } catch (error) {
        callHook(() => {
          throw error;
        });
      }
    };

    const contained = (step: () => void) => {
      try {
        step();
      } catch (cause) {
        fault(cause);
      }
    };

    const write = (record: Uint8Array<ArrayBuffer>) => {
      transport.write(record).catch((cause: unknown) =>
        contained(() => {
          if (phase.step === "open") return phase.channel.close();
          if (phase.step === "done") return;
          refuse(
            new MeshInitiatorError({
              failure: "closed",
              detail: `The transport failed during the handshake: ${String(cause)}`,
            }),
          );
        }),
      );
    };

    const readCertificate = (record: Uint8Array) => {
      const verified = verifyMeshStaticKeyCertificate(
        parseMeshCertificate(record),
        {
          identityPublicKey: options.identityPublicKey,
          environmentId: options.environmentId,
          nowSeconds: options.nowSeconds,
        },
        options.crypto,
      );
      // A pinned key of the wrong length or a clock reading that is not whole seconds is this side's input, not the responder's doing.
      if (!verified.ok && verified.reason === "invalid_input") {
        throw new MeshInitiatorError({
          failure: "internal",
          detail: "The pinned identity key or the clock reading is not usable.",
        });
      }
      if (!verified.ok) {
        return refuse(
          new MeshInitiatorError({
            failure: verified.reason === "expired" ? "certificate_expired" : "identity_refused",
            detail: `The responder's certificate did not verify (${verified.reason}).`,
          }),
          "violation",
        );
      }
      const ephemeralPrivateKey = drawEphemeralKey(options.crypto);
      if (isMeshInitiatorError(ephemeralPrivateKey)) return refuse(ephemeralPrivateKey);
      const nk = createNkInitiatorWith({
        responderStaticPublicKey: verified.staticPublicKey,
        ephemeralPrivateKey,
        primitives: options.crypto,
      });
      phase = { step: "reply", nk };
      write(meshRecord(nk.writeFirst()));
    };

    const readReply = (nk: NkInitiator, record: Uint8Array) => {
      let established: ReturnType<NkInitiator["readSecond"]>;
      try {
        established = nk.readSecond(record);
      } catch (error) {
        // Only the holder of the certified static key can answer the first message; anything else that throws here is this side's, and the pump reports it as internal.
        if (!isPeerViolation(error)) throw error;
        return refuse(
          new MeshInitiatorError({
            failure: "identity_refused",
            detail: "The responder's reply did not authenticate.",
          }),
          "violation",
        );
      }
      let features: number;
      try {
        features = decodeMeshFeatures(established.payload);
      } catch {
        // The reply authenticated, so this is the certified key's holder sending a bad feature list: the only way decoding fails.
        return refuse(
          new MeshInitiatorError({
            failure: "malformed_reply",
            detail: "The responder's reply carries no valid feature list.",
          }),
          "violation",
        );
      }
      const channel: MeshChannel = createMeshChannel({
        transport: established.transport,
        role: "initiator",
        features,
        write,
        onMissed: () => callHook(options.onMissed),
        accept: (streamId, kind, head) => {
          if (kind === "control") {
            const notice = decoder.decode(head);
            if (notice === "drain") callHook(options.onDrain);
            else if (notice.startsWith(TICKET_NOTICE)) {
              const ticket = notice.slice(TICKET_NOTICE.length);
              callHook(() => options.onTicket(ticket));
            }
            return undefined;
          }
          // Only a channel kept for it takes the responder's own HTTP streams.
          return kind === "http" ? options.accept?.(streamId, channel) : undefined;
        },
        onClose: (violation) => {
          stopKeepalive?.();
          phase = { step: "done" };
          callHook(() => options.onClose(channel, violation));
          transport.reset(violation === undefined ? undefined : "violation");
        },
      });
      phase = { step: "open", channel };
      const { hello } = options;
      if (hello !== undefined) {
        // Taken only by the one taken byte, alone in the stream's only data frame.
        const frames: Array<Uint8Array> = [];
        channel.end(
          channel.open("control", hello.statement(established.transport.handshakeHash), {
            data: (bytes) => {
              frames.push(bytes);
            },
            end: () =>
              callHook(() =>
                hello.answered(
                  frames.length === 1 && frames[0]?.length === 1 && frames[0][0] === TAKEN,
                ),
              ),
            reset: () => callHook(() => hello.answered(false)),
            credit: () => {},
          }),
        );
      }
      // A responder that did not offer keepalives would close the channel on a PING.
      if ((features & MESH_FEATURE_KEEPALIVE) !== 0) {
        stopKeepalive = options.every(MESH_KEEPALIVE_INTERVAL_MS, () => channel.keepaliveTick());
      }
      settled = true;
      resolve(channel);
    };

    const onRecord = (record: Uint8Array) => {
      switch (phase.step) {
        case "certificate":
          return readCertificate(record);
        case "reply":
          return readReply(phase.nk, record);
        case "open":
          phase.channel.receive(record);
          return;
        case "done":
          return;
      }
    };

    const ended = () => {
      if (phase.step === "open") return phase.channel.close();
      if (phase.step === "done") return;
      refuse(
        new MeshInitiatorError({
          failure: "closed",
          detail: "The transport ended before the handshake finished.",
        }),
      );
    };

    const pump = async () => {
      while (true) {
        let chunk: Uint8Array | undefined;
        try {
          chunk = await transport.read();
        } catch {
          chunk = undefined;
        }
        if (finished()) return;
        if (chunk === undefined) return ended();
        for (const record of records.push(chunk)) {
          onRecord(record);
          if (finished()) return;
        }
      }
    };
    pump().catch(fault);
  });
}
