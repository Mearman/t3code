// @effect-diagnostics nodeBuiltinImport:off - A proxy that can go dark stands in for a dead route.
import * as NodeNet from "node:net";

import * as Effect from "effect/Effect";

/** A proxy to `url` that can swallow every byte both ways, and counts connections made. */
export const darkeningProxy = (url: string) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<{
          readonly url: string;
          readonly setDark: (dark: boolean) => void;
          readonly connections: () => number;
          readonly server: NodeNet.Server;
          readonly sockets: Set<NodeNet.Socket>;
        }>((resolve) => {
          const target = new URL(url);
          let dark = false;
          let connections = 0;
          const sockets = new Set<NodeNet.Socket>();
          const server = NodeNet.createServer((client) => {
            connections += 1;
            const upstream = NodeNet.connect(Number(target.port), target.hostname);
            for (const socket of [client, upstream]) {
              sockets.add(socket);
              socket.on("error", () => {});
              socket.on("close", () => {
                client.destroy();
                upstream.destroy();
              });
            }
            client.on("data", (chunk: Buffer) => {
              if (!dark) upstream.write(chunk);
            });
            upstream.on("data", (chunk: Buffer) => {
              if (!dark) client.write(chunk);
            });
          });
          server.listen(0, "127.0.0.1", () => {
            const address = server.address();
            const port = typeof address === "object" && address !== null ? address.port : 0;
            resolve({
              url: `http://127.0.0.1:${port}/`,
              setDark: (value) => {
                dark = value;
              },
              connections: () => connections,
              server,
              sockets,
            });
          });
        }),
    ),
    (proxy) =>
      Effect.sync(() => {
        for (const socket of proxy.sockets) socket.destroy();
        proxy.server.close();
      }),
  );
