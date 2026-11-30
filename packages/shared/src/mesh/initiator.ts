import type { EnvironmentId } from "@t3tools/contracts";
import * as Base64Url from "effect/encoding/Base64Url";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

import {
  createMeshChannel,
  createMeshRecordReader,
  decodeMeshFeatures,
  MESH_FEATURE_KEEPALIVE,
  MESH_TICKET_BYTES,
  type MeshChannel,
  meshRecord,
  parseMeshCertificate,
} from "./channel.ts";
import type { MeshCrypto } from "./crypto.ts";
import { MeshProtocolError } from "./errors.ts";
import { verifyMeshStaticKeyCertificate } from "./identity.ts";
import { MESH_KEEPALIVE_INTERVAL_MS } from "./keepalive.ts";
import { createNkInitiatorWith, type NkInitiator, NOISE_KEY_BYTES } from "./noise.ts";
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
  /** Something on this side threw during the handshake that no other failure names: a primitive (an X25519 agreement included, since the core refuses a small-order key before the provider sees it), the timer, or the transport's reset. */
  "internal",
  /** The pinned identity key or the clock reading the caller gave is unusable; no other route or retry can cure it. */
  "invalid_input",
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
  /** The responder takes no new streams on this channel. Runs before the initiator retires it (which happens even if this throws), so the caller can drop the channel before waiting requests, woken by the retirement, ask `waitForMeshStream`'s `fresh` for another. The retired channel closes itself once its last stream ends. */
  readonly onDrain: () => void;
  /**
   * The ticket to present, read only once the certificate has verified as the pinned identity's, so it goes to no other machine. It rides encrypted in the first handshake message, and a ticket is single use, so the store gives it up as it is taken. Undefined to present none.
   */
  readonly takeTicket?: () => Uint8Array | undefined;
  /**
   * A ticket the responder issued on this channel, for the caller to hand back through `takeTicket` when it opens the next channel to the same identity. Whoever opens that transport also marks it as resuming (`t3-mesh-resume`), so a full anonymous pool lets it wait for its first message.
   */
  readonly onTicket: (ticket: Uint8Array) => void;
  /** The route missed too many keepalives in a row; the channel closes right after. */
  readonly onMissed: () => void;
  /** Runs once when an established channel closes, with the violation that closed it, or nothing. */
  readonly onClose: (channel: MeshChannel, violation: unknown) => void;
}

// Each hook runs in its own microtask, so one that throws can neither be read as the responder's violation nor stop the channel's own bookkeeping. Its error is the caller's and is thrown from that microtask, as a throwing event listener's is: in Node, an uncaught exception that ends the process unless the caller handles `uncaughtException`.
const callHook = (hook: () => void) => queueMicrotask(hook);

const isMeshProtocolError = Schema.is(MeshProtocolError);
/** A protocol error the peer's bytes caused, as against a failure on this side. */
const isPeerViolation = (error: unknown) => isMeshProtocolError(error) && error.channelFatal;

const describeError = (cause: unknown) => (cause instanceof Error ? cause.message : String(cause));

const TICKET_NOTICE = "ticket ";
const decoder = new TextDecoder();

function drawEphemeralKey(crypto: MeshCrypto): Uint8Array | MeshInitiatorError {
  let bytes: Uint8Array;
  try {
    bytes = crypto.randomBytes(NOISE_KEY_BYTES);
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
  if (bytes.length !== NOISE_KEY_BYTES) {
    return new MeshInitiatorError({
      failure: "random_failed",
      detail: `The random-bytes function gave ${bytes.length} bytes for ${NOISE_KEY_BYTES}.`,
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
 * Opens the mesh channel as its initiator over any transport. It reads the responder's certificate and uses only a static key the pinned identity certified for the environment; until that verifies, it writes nothing, and then only the first handshake message. A certificate whose signature does not verify is `identity_refused` whatever its dates, so only the identity's own certificate can be `certificate_expired`. Features are what the encrypted reply offered; keepalives run only when offered. Every stream the responder opens is refused once read, and `drain` and `ticket` notices reach the caller. Resolves with the channel, or rejects with `MeshInitiatorError` after resetting the transport. Until the channel is handed over: the transport ending, a read that rejects or a write that rejects is `closed`; a random-bytes function that throws or gives other than the bytes asked for is `random_failed`; an unusable pinned key or clock reading is `invalid_input`; the AEAD failing to open the reply, or a key of small order in the reply or the certificate (found by the core itself, before the provider is asked), is `identity_refused`, as the responder's bytes; anything else on this side that throws (any primitive, an X25519 agreement included, the timer, the transport's reset) is `internal`. After the hand-over, a write that rejects closes the channel. The transport's methods must not throw synchronously; that is outside this contract. Hooks run in their own microtasks, so a hook that throws is the caller's error and never the responder's violation: it is thrown from that microtask, which in Node is an uncaught exception that ends the process unless the caller handles `uncaughtException`. So is a transport reset that throws while the channel closes for the responder; one that throws when the caller closes the channel throws to that caller.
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

    // Anything the pump throws outside the channel's own handling ends here. Before the channel is handed over it fails the opening; after, it can only be the transport's reset throwing as the channel closes, and that error is the caller's, thrown from a microtask (in Node, an uncaught exception that ends the process unless handled). The keepalive starts only in the step that hands the channel over, so nothing here has one to stop.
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
          failure: "invalid_input",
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
      let nk: NkInitiator;
      try {
        nk = createNkInitiatorWith({
          responderStaticPublicKey: verified.staticPublicKey,
          ephemeralPrivateKey,
          primitives: options.crypto,
        });
      } catch (error) {
        // The ephemeral key's length is checked above and a certified key is always 32 bytes, so a refused input here is a certified static key no agreement can use (small order): the responder's bytes, signed by the identity it claims.
        if (!isMeshProtocolError(error) || error.reason !== "invalid_input") throw error;
        return refuse(
          new MeshInitiatorError({
            failure: "identity_refused",
            detail: "The responder's certificate names a static key no key agreement can use.",
          }),
          "violation",
        );
      }
      phase = { step: "reply", nk };
      const ticket = options.takeTicket?.();
      write(meshRecord(nk.writeFirst(ticket?.length === MESH_TICKET_BYTES ? ticket : undefined)));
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
        accept: (_streamId, kind, head) => {
          if (kind === "control") {
            const notice = decoder.decode(head);
            if (notice === "drain") {
              // The hook runs first, so a caller can drop the channel before its woken waiters ask for
              // a fresh one; the channel retires even if the hook throws.
              callHook(() => {
                try {
                  options.onDrain();
                } finally {
                  channel.retire();
                }
              });
            } else if (notice.startsWith(TICKET_NOTICE)) {
              // Only a ticket of the size a first message carries is kept; anything else is noise.
              const ticket = Base64Url.decode(notice.slice(TICKET_NOTICE.length));
              if (Result.isSuccess(ticket) && ticket.success.length === MESH_TICKET_BYTES) {
                const issued = ticket.success;
                callHook(() => options.onTicket(issued));
              }
            }
          }
          return undefined;
        },
        onClose: (violation) => {
          stopKeepalive?.();
          phase = { step: "done" };
          callHook(() => options.onClose(channel, violation));
          transport.reset(violation === undefined ? undefined : "violation");
        },
      });
      phase = { step: "open", channel };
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
