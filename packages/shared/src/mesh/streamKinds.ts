import { MESH_FEATURE_WS_STREAMS } from "./channel.ts";
import type { MeshStreamKind } from "./mux.ts";

const HTTP_ONLY: ReadonlySet<MeshStreamKind> = new Set(["http"]);
const HTTP_AND_WS: ReadonlySet<MeshStreamKind> = new Set(["http", "ws"]);

/**
 * The stream kinds a side that accepts streams hands to its own HTTP listener, given the features the handshake agreed; every other kind it is opened with is refused. `http` carries one HTTP/1.1 connection; `ws` carries one connection that upgrades to a WebSocket (the RPC socket at `/ws`), and is taken only when `MESH_FEATURE_WS_STREAMS` was agreed, so an initiator opens one only when the responder offered it. `relay` and `control` streams never reach a listener.
 */
export function meshListenerStreamKinds(features: number): ReadonlySet<MeshStreamKind> {
  return (features & MESH_FEATURE_WS_STREAMS) === 0 ? HTTP_ONLY : HTTP_AND_WS;
}
