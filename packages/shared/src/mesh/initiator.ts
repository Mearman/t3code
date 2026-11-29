import type { EnvironmentId } from "@t3tools/contracts";
import * as Schema from "effect/Schema";

import {
  createMeshChannel,
  createMeshRecordReader,
  decodeMeshFeatures,
  MESH_FEATURE_KEEPALIVE,
  type MeshChannel,
  meshRecord,
  parseMeshCertificate,
} from "./channel.ts";
import type { MeshCrypto } from "./crypto.ts";
import { verifyMeshStaticKeyCertificate } from "./identity.ts";
import { MESH_KEEPALIVE_INTERVAL_MS } from "./keepalive.ts";
import { createNkInitiatorWith, type NkInitiator } from "./noise.ts";
import type { MeshRecordTransport } from "./transport.ts";

const MeshInitiatorFailure = Schema.Literals([
  /** The certificate is not the pinned identity's for this environment, or the reply did not authenticate. */
  "identity_refused",
  /** The pinned identity signed the certificate, and its `notAfter` has passed by this side's clock. */
  "certificate_expired",
  /** The transport ended or failed before the handshake finished. */
  "closed",
  /** The random-bytes function threw, or gave other than the bytes asked for. */
  "random_failed",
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
}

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
      detail: `The random-bytes function threw: ${cause instanceof Error ? cause.message : String(cause)}`,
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
 * Opens the mesh channel as its initiator over any transport. It reads the responder's certificate and uses only a static key the pinned identity certified for the environment; until that verifies, it writes nothing, and then only the first handshake message. A certificate whose signature does not verify is `identity_refused` whatever its dates, so only the identity's own certificate can be `certificate_expired`. Features are what the encrypted reply offered; keepalives run only when offered. Every stream the responder opens is refused once read, and `drain` and `ticket` notices reach the caller. Resolves with the channel, or rejects with `MeshInitiatorError` after resetting the transport.
 */
export function openMeshInitiator(options: MeshInitiatorOptions): Promise<MeshChannel> {
  const { transport } = options;
  const records = createMeshRecordReader();
  return new Promise<MeshChannel>((resolve, reject) => {
    let phase: Phase = { step: "certificate" };
    // A function, not a test of `phase` inline: the hooks below change it, which narrowing cannot see.
    const finished = () => phase.step === "done";
    let stopKeepalive: (() => void) | undefined;

    const refuse = (error: MeshInitiatorError, reason?: "violation") => {
      phase = { step: "done" };
      transport.reset(reason);
      reject(error);
    };

    const write = (record: Uint8Array<ArrayBuffer>) => {
      transport.write(record).catch((cause: unknown) => {
        if (phase.step === "open") return phase.channel.close();
        if (phase.step === "done") return;
        refuse(
          new MeshInitiatorError({
            failure: "closed",
            detail: `The transport failed during the handshake: ${String(cause)}`,
          }),
        );
      });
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
      let features: number;
      try {
        established = nk.readSecond(record);
        features = decodeMeshFeatures(established.payload);
      } catch {
        // Only the holder of the certified static key can answer the first message.
        return refuse(
          new MeshInitiatorError({
            failure: "identity_refused",
            detail: "The responder's reply did not authenticate.",
          }),
          "violation",
        );
      }
      const channel: MeshChannel = createMeshChannel({
        transport: established.transport,
        role: "initiator",
        features,
        write,
        onMissed: options.onMissed,
        accept: (_streamId, kind, head) => {
          if (kind === "control") {
            const notice = decoder.decode(head);
            if (notice === "drain") options.onDrain();
            else if (notice.startsWith(TICKET_NOTICE)) {
              options.onTicket(notice.slice(TICKET_NOTICE.length));
            }
          }
          return undefined;
        },
        onClose: (violation) => {
          stopKeepalive?.();
          phase = { step: "done" };
          transport.reset(violation === undefined ? undefined : "violation");
          options.onClose(channel, violation);
        },
      });
      phase = { step: "open", channel };
      // A responder that did not offer keepalives would close the channel on a PING.
      if ((features & MESH_FEATURE_KEEPALIVE) !== 0) {
        stopKeepalive = options.every(MESH_KEEPALIVE_INTERVAL_MS, () => channel.keepaliveTick());
      }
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
    void pump();
  });
}
