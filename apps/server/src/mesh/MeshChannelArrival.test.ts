import { describe, expect, it } from "vite-plus/test";

import { meshHandshakeArrival } from "./MeshChannelRoute.ts";

describe("meshHandshakeArrival", () => {
  it("takes where the connection arrived and its peer from the raw socket's two ends", () => {
    // Every end differs, so a swap or a forwarded value shows.
    const arrival = meshHandshakeArrival(
      {
        host: "box:3773",
        "x-forwarded-host": "box.tail.ts.net",
        "x-forwarded-for": "100.64.0.9",
      },
      { localAddress: "192.168.1.20", remoteAddress: "127.0.0.1" },
    );
    expect(arrival).toEqual({
      host: "box:3773",
      forwardedHost: "box.tail.ts.net",
      localAddress: "192.168.1.20",
      peerAddress: "127.0.0.1",
    });
  });
});
