import { describe, expect, it } from "vite-plus/test";

import {
  MESH_FEATURE_KEEPALIVE,
  MESH_FEATURE_WS_STREAMS,
  MESH_SUPPORTED_FEATURES,
} from "./channel.ts";
import { meshListenerStreamKinds } from "./streamKinds.ts";

describe("meshListenerStreamKinds", () => {
  it("takes http streams whatever was agreed, as an earlier build does", () => {
    expect([...meshListenerStreamKinds(0)]).toEqual(["http"]);
    expect([...meshListenerStreamKinds(MESH_FEATURE_KEEPALIVE)]).toEqual(["http"]);
  });

  it("takes ws streams only once the handshake agreed them", () => {
    expect([...meshListenerStreamKinds(MESH_FEATURE_WS_STREAMS)].toSorted()).toEqual([
      "http",
      "ws",
    ]);
    expect(meshListenerStreamKinds(MESH_SUPPORTED_FEATURES).has("ws")).toBe(true);
  });

  it("never hands a listener relay or control streams", () => {
    const every = meshListenerStreamKinds(0xffff_ffff);
    expect(every.has("relay")).toBe(false);
    expect(every.has("control")).toBe(false);
  });
});
