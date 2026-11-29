import { meshRecord, MESH_MAX_RECORD_BYTES } from "@t3tools/shared/mesh/channel";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { WebSocket, WebSocketServer } from "ws";

import { meshWebSocketRecordPipe } from "./MeshChannelWebSocket.ts";

// One whole record's message: its header and the largest Noise message.
const WHOLE = meshRecord(new Uint8Array(MESH_MAX_RECORD_BYTES - 2));

/** A server-side socket and the client that sends to it, on loopback. */
const pair = Effect.acquireRelease(
  Effect.promise(
    () =>
      new Promise<{ server: WebSocket; client: WebSocket; wss: WebSocketServer }>((resolve) => {
        const wss = new WebSocketServer({ port: 0, host: "127.0.0.1" }, () => {
          const address = wss.address();
          if (address === null || typeof address === "string")
            throw new Error("Expected a TCP address.");
          const client = new WebSocket(`ws://127.0.0.1:${address.port}`);
          wss.once("connection", (server) =>
            client.once("open", () => resolve({ server, client, wss })),
          );
        });
      }),
  ),
  ({ client, wss }) =>
    Effect.promise(
      () =>
        new Promise<void>((resolve) => {
          client.terminate();
          wss.close(() => resolve());
        }),
    ),
);

it.effect("pauses a socket whose records wait unread, and resumes it once they are read", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { server, client } = yield* pair;
      const pipe = meshWebSocketRecordPipe(server);
      // Two whole records unread are past the high-water mark.
      let arrived = 0;
      const both = new Promise<void>((resolve) =>
        server.on("message", () => {
          arrived += 1;
          if (arrived === 2) resolve();
        }),
      );
      client.send(WHOLE);
      client.send(WHOLE);
      yield* Effect.promise(() => both);
      expect(server.isPaused).toBe(true);
      expect((yield* pipe.nextRecord).length).toBe(WHOLE.length - 2);
      expect(server.isPaused).toBe(false);
      expect((yield* pipe.nextRecord).length).toBe(WHOLE.length - 2);
      // A message sent after the pause still arrives.
      client.send(meshRecord(Uint8Array.of(7)));
      expect([...(yield* pipe.nextRecord)]).toEqual([7]);
    }),
  ),
);
