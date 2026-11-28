// A relay carries a channel between two machines that cannot reach each other. It runs no crypto
// of its own: the inner channel is end to end, so these are only its routing and limits.

/** Relays a channel may pass through. A relayed channel never asks for another relay. */
export const MESH_RELAY_MAX_HOPS = 1;

/** A route through the linked machine `via`, a candidate beside the target's own addresses. */
export interface MeshRelayRouteCandidate {
  readonly key: string;
  readonly kind: "relay";
  /** The relay's fingerprint, normalised. */
  readonly via: string;
}

/** Added to a relay's measured round trip, which already spans both hops, so direct wins a tie. */
export const MESH_RELAY_ROUTE_COST_MS = 20;

const FINGERPRINT = /^[A-Z2-7]{32}$/u;

/** A fingerprint as typed, printed or carried in a header, normalised; undefined if it is none. */
export function normaliseMeshFingerprint(text: string): string | undefined {
  const normalised = text.replace(/[\s-]/gu, "").toUpperCase();
  return FINGERPRINT.test(normalised) ? normalised : undefined;
}

export function meshRelayRouteCandidate(via: string): MeshRelayRouteCandidate {
  const normalised = normaliseMeshFingerprint(via) ?? via;
  return { key: `relay:${normalised}`, kind: "relay", via: normalised };
}

export interface MeshRelayLimits {
  /** Relayed channels open at once, from every source together and from one. */
  readonly maxChannels: number;
  readonly maxChannelsPerSource: number;
  /** Bytes one source may send in a burst, both ways together, and how fast that refills. */
  readonly burstBytesPerSource: number;
  readonly bytesPerSecondPerSource: number;
}

export const MESH_RELAY_DEFAULT_LIMITS: MeshRelayLimits = {
  maxChannels: 16,
  maxChannelsPerSource: 4,
  burstBytesPerSource: 64 * 1024 * 1024,
  bytesPerSecondPerSource: 1024 * 1024,
};

/** One relayed channel's hold on its source's allowance. */
export interface MeshRelayLease {
  /** Counts `bytes` carried; false once the source's allowance is spent, and the channel ends. */
  spend(bytes: number): boolean;
  release(): void;
}

interface SourceState {
  channels: number;
  tokens: number;
  refilledAtMillis: number;
}

/**
 * Admits relayed channels within `limits`. A source is whoever asked for the channel, as the
 * session it authenticated with; its byte allowance outlives its channels, so reopening one does
 * not refill it.
 */
export function createMeshRelayAdmissions(limits: MeshRelayLimits, nowMillis: () => number) {
  const sources = new Map<string, SourceState>();
  let total = 0;
  const refill = (state: SourceState) => {
    const now = nowMillis();
    const earned = ((now - state.refilledAtMillis) / 1000) * limits.bytesPerSecondPerSource;
    state.tokens = Math.min(limits.burstBytesPerSource, state.tokens + Math.max(0, earned));
    state.refilledAtMillis = now;
  };
  return {
    get open() {
      return total;
    },
    acquire(source: string): MeshRelayLease | undefined {
      const state = sources.get(source) ?? {
        channels: 0,
        tokens: limits.burstBytesPerSource,
        refilledAtMillis: nowMillis(),
      };
      refill(state);
      if (total >= limits.maxChannels || state.channels >= limits.maxChannelsPerSource) {
        return undefined;
      }
      if (state.tokens <= 0) return undefined;
      sources.set(source, state);
      state.channels += 1;
      total += 1;
      let released = false;
      return {
        spend(bytes) {
          refill(state);
          state.tokens -= bytes;
          return state.tokens >= 0;
        },
        release() {
          if (released) return;
          released = true;
          state.channels -= 1;
          total -= 1;
          refill(state);
          // A source with nothing open and a full allowance is the same as one never seen.
          if (state.channels === 0 && state.tokens >= limits.burstBytesPerSource) {
            sources.delete(source);
          }
        },
      };
    },
  };
}
