import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

import type { MeshPresence } from "./identity.ts";

/**
 * Where machines on one network announce themselves: an IPv4 Local Scope group (RFC 2365) and an
 * IPv6 link-local group (ff02, so no router forwards it), both on a port of its own that never
 * contends with a system mDNS responder on 5353.
 */
export const MESH_DISCOVERY_MULTICAST_GROUP = "239.255.84.51";
export const MESH_DISCOVERY_MULTICAST_GROUP_IPV6 = "ff02::5433";
export const MESH_DISCOVERY_PORT = 41763;
/** One datagram that fits an Ethernet frame unfragmented, with room for IP and UDP headers. */
export const MESH_DISCOVERY_MAX_PACKET_BYTES = 1400;

const PROTOCOL = "t3code-mesh/v1";

/**
 * A datagram on the discovery group: a presence statement, or a query asking every machine that
 * hears it to announce itself now rather than at its next interval.
 */
export type MeshDiscoveryPacket =
  | { readonly type: "presence"; readonly presence: MeshPresence }
  | { readonly type: "query" };

const Packet = Schema.Union([
  Schema.Struct({
    protocol: Schema.Literal(PROTOCOL),
    type: Schema.Literal("presence"),
    // Checked by `verifyMeshPresence`, which owns the statement's shape.
    presence: Schema.Unknown,
  }),
  Schema.Struct({ protocol: Schema.Literal(PROTOCOL), type: Schema.Literal("query") }),
]);
const decodePacket = Schema.decodeUnknownResult(Schema.fromJsonString(Packet));

const utf8Encoder = new TextEncoder();
const utf8Decoder = new TextDecoder("utf-8", { fatal: true });

/** The datagram for a packet, or undefined when it would not fit in one. */
export function encodeMeshDiscoveryPacket(packet: MeshDiscoveryPacket): Uint8Array | undefined {
  const bytes = utf8Encoder.encode(JSON.stringify({ protocol: PROTOCOL, ...packet }));
  return bytes.length <= MESH_DISCOVERY_MAX_PACKET_BYTES ? bytes : undefined;
}

/**
 * A received datagram as a query, or as a presence statement still to be verified. Anything else,
 * including another protocol version, is undefined and is dropped without a reply.
 */
export function decodeMeshDiscoveryPacket(
  bytes: Uint8Array,
):
  | { readonly type: "presence"; readonly presence: unknown }
  | { readonly type: "query" }
  | undefined {
  if (bytes.length > MESH_DISCOVERY_MAX_PACKET_BYTES) return undefined;
  let text: string;
  try {
    text = utf8Decoder.decode(bytes);
  } catch {
    return undefined;
  }
  const decoded = decodePacket(text);
  if (Result.isFailure(decoded)) return undefined;
  return decoded.success.type === "query"
    ? { type: "query" }
    : { type: "presence", presence: decoded.success.presence };
}
