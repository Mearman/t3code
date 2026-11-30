import type { MeshResumption } from "@t3tools/shared/mesh/resumption";

/** A resumption a machine's responder handed out, and the address of the channel that earned it. */
export interface MeshTicket {
  readonly resumption: MeshResumption;
  readonly url: string;
}

/**
 * The latest resumption each identity's responder handed out, kept by fingerprint. A ticket is
 * single use and offered only at the address that earned it, so a host that took another address
 * gets nothing it can redeem.
 */
export const makeMeshTickets = () => {
  const kept = new Map<string, MeshTicket>();
  return {
    /**
     * A channel at `url` was handed `resumption`; it replaces any older ticket for the identity.
     */
    earned: (fingerprint: string, resumption: MeshResumption, url: string) => {
      kept.set(fingerprint, { resumption, url });
    },
    /**
     * Takes the ticket for a dial to `url`, which then holds it; none when it was earned elsewhere.
     */
    take: (fingerprint: string, url: string): MeshTicket | undefined => {
      const ticket = kept.get(fingerprint);
      if (ticket?.url !== url) return undefined;
      kept.delete(fingerprint);
      return ticket;
    },
    /**
     * Returns a ticket whose upgrade never went out, or was answered 503, as the responder keeps it
     * then. A ticket earned while the dial was out is newer, so it stays.
     */
    giveBack: (fingerprint: string, ticket: MeshTicket) => {
      if (!kept.has(fingerprint)) kept.set(fingerprint, ticket);
    },
  };
};
