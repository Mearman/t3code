import { MESH_KEEPALIVE_PAYLOAD_BYTES } from "./mux.ts";

/** How often an initiator checks a channel it holds, and sends a keepalive if it has been quiet. */
export const MESH_KEEPALIVE_INTERVAL_MS = 15_000;
/** Keepalives left unanswered in a row before the initiator counts the route as failed. */
export const MESH_KEEPALIVE_MAX_MISSES = 3;

/**
 * An initiator's keepalive for one channel, driven by `tick` once per interval. Anything the
 * peer sends shows the route is alive, so a busy route is never probed; only a quiet one is
 * sent a PING, and only a PONG echoing the latest one counts as its answer. After
 * `MESH_KEEPALIVE_MAX_MISSES` unanswered in a row, `onMissed` runs once and the keepalive stops.
 */
export function createMeshKeepalive(options: {
  readonly ping: (payload: Uint8Array) => void;
  readonly onMissed: () => void;
}) {
  let heard = false;
  let unanswered = 0;
  let sent = 0n;
  let done = false;
  return {
    /** A record from the peer that was not a keepalive. */
    traffic() {
      heard = true;
    },
    /** A PONG from the peer, with its payload. */
    pong(payload: Uint8Array) {
      if (payload.length !== MESH_KEEPALIVE_PAYLOAD_BYTES || unanswered === 0) return;
      const echoed = new DataView(payload.buffer, payload.byteOffset).getBigUint64(0);
      if (echoed === sent) heard = true;
    },
    tick() {
      if (done) return;
      if (heard) {
        heard = false;
        unanswered = 0;
        return;
      }
      if (unanswered >= MESH_KEEPALIVE_MAX_MISSES) {
        done = true;
        options.onMissed();
        return;
      }
      unanswered += 1;
      sent += 1n;
      const payload = new Uint8Array(MESH_KEEPALIVE_PAYLOAD_BYTES);
      new DataView(payload.buffer).setBigUint64(0, sent);
      options.ping(payload);
    },
  };
}
