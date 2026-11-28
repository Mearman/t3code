import type { EnvironmentId } from "@t3tools/contracts";

// Not a package export: tests build statements a correct signer would refuse to make.

const utf8 = new TextEncoder();

/** The bytes one signed statement covers: its context, then its environment, then its parts. */
export function signedMessage(
  context: string,
  environmentId: EnvironmentId,
  ...parts: Array<Uint8Array>
) {
  const id = utf8.encode(environmentId);
  const head = utf8.encode(context);
  const out = new Uint8Array(
    head.length + 2 + id.length + parts.reduce((total, part) => total + part.length, 0),
  );
  out.set(head);
  new DataView(out.buffer).setUint16(head.length, id.length);
  out.set(id, head.length + 2);
  let offset = head.length + 2 + id.length;
  for (const part of parts) {
    out.set(part, offset);
    offset += part.length;
  }
  return out;
}

export function uint64(value: number) {
  const out = new Uint8Array(8);
  const view = new DataView(out.buffer);
  view.setUint32(0, Math.floor(value / 2 ** 32));
  view.setUint32(4, value % 2 ** 32);
  return out;
}

const PRESENCE_CONTEXT = "t3code-mesh/v1 presence\u0000";

export interface PresenceBody {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly urls: ReadonlyArray<string>;
  readonly issuedAt: number;
  readonly notAfter: number;
}

/** What a presence statement's signature covers. */
export function presenceMessage(body: PresenceBody, identityPublicKey: Uint8Array) {
  return signedMessage(
    PRESENCE_CONTEXT,
    body.environmentId,
    identityPublicKey,
    uint64(body.issuedAt),
    uint64(body.notAfter),
    utf8.encode(JSON.stringify([body.label, body.urls])),
  );
}
