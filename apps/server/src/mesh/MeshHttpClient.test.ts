// @effect-diagnostics nodeBuiltinImport:off - Node's own HTTP client is the reference here.
import * as NodeHttp from "node:http";

import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import { NodeHttpServer } from "@effect/platform-node";
import { type ByteStream, meshByteStream } from "@t3tools/shared/mesh/byteStream";
import type { MeshChannel } from "@t3tools/shared/mesh/channel";
import { createHttpRequestParser, createHttpResponseParser } from "@t3tools/shared/mesh/http1";
import { sendMeshHttpRequest } from "@t3tools/shared/mesh/httpClient";
import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/identity";
import { meshOriginFor } from "@t3tools/shared/mesh/origin";
import { encodeWebSocketFrame } from "@t3tools/shared/mesh/webSocket";
import { connectMeshWebSocket } from "@t3tools/shared/mesh/webSocketClient";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Base64 from "effect/encoding/Base64";
import * as Layer from "effect/Layer";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import { certified, rawChannel, serveMachine, withIdentity } from "./MeshChannel.testkit.ts";

const box = descriptorOf("environment-box", "Box");
const encoder = new TextEncoder();
const decoder = new TextDecoder();
const EMPTY = new Uint8Array(0);
const random = (length: number) => crypto.getRandomValues(new Uint8Array(length));

/** Routes that say exactly what Node read, and answer in each shape a response can take. */
const capture = Effect.gen(function* () {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const node = NodeHttpServerRequest.toIncomingMessage(request);
  const body = new Uint8Array(yield* request.arrayBuffer);
  return HttpServerResponse.jsonUnsafe({
    method: node.method,
    url: node.url,
    headers: node.rawHeaders,
    body: Base64.encode(body),
  });
}).pipe(Effect.orDie);

const routes = Layer.mergeAll(
  HttpRouter.add("*", "/test/capture", capture),
  HttpRouter.add(
    "GET",
    "/test/stream",
    Effect.succeed(
      HttpServerResponse.stream(Stream.make(encoder.encode("one "), encoder.encode("two")), {
        contentType: "text/plain",
      }),
    ),
  ),
  HttpRouter.add("GET", "/test/empty", Effect.succeed(HttpServerResponse.empty({ status: 204 }))),
  HttpRouter.add(
    "GET",
    "/test/not-modified",
    Effect.succeed(HttpServerResponse.empty({ status: 304 })),
  ),
  // Upgrades as the `/ws` route's RPC server does, through `request.upgrade`, and echoes.
  HttpRouter.add(
    "GET",
    "/test/ws",
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const socket = yield* request.upgrade;
      const reader = yield* socket.reader;
      const writer = yield* socket.writer;
      while (true) for (const chunk of yield* reader.pull) yield* writer.write(chunk);
    }).pipe(Effect.scoped, Effect.ignore, Effect.as(HttpServerResponse.empty())),
  ),
);

const machine = Effect.gen(function* () {
  const identity = generateMeshIdentityKeyPair();
  const served = yield* serveMachine({
    descriptor: withIdentity(box, identity),
    proof: identity,
    channel: certified(identity, box.environmentId),
    routes,
  });
  const raw = yield* rawChannel(served.url, identity, box.environmentId);
  if (raw.channel === undefined) return yield* Effect.die("no channel");
  return { url: served.url, channel: raw.channel };
});

/** A fresh stream on `channel`, handed to the server's own listener by its responder. */
function streamOn(channel: MeshChannel): ByteStream {
  const opened = meshByteStream(channel);
  opened.attach(channel.open("http", EMPTY, opened.handlers));
  return opened.stream;
}

/** Node's reading of a request's bytes: what it parsed, or that it refused them. */
async function nodeReads(channel: MeshChannel, bytes: Uint8Array) {
  const stream = streamOn(channel);
  await stream.write(bytes);
  const parser = createHttpResponseParser({ requestMethod: "POST", upgradeRequested: false });
  let status = 0;
  let body = "";
  try {
    while (true) {
      const chunk = await stream.read();
      const events = chunk === undefined ? parser.finish() : parser.push(chunk);
      for (const event of events) {
        if (event.type === "head") status = event.head.status;
        if (event.type === "body") body += decoder.decode(event.data, { stream: true });
        if (event.type === "complete") {
          stream.reset();
          if (status !== 200) return { accepted: false } as const;
          const read: { method: string; url: string; headers: Array<string>; body: string } =
            JSON.parse(body);
          const headers: Array<readonly [string, string]> = [];
          for (let index = 0; index < read.headers.length; index += 2) {
            headers.push([
              (read.headers[index] ?? "").toLowerCase(),
              read.headers[index + 1] ?? "",
            ]);
          }
          const sent = Result.getOrThrow(Base64.decode(read.body));
          return {
            accepted: true,
            method: read.method,
            target: read.url,
            headers,
            body: [...sent],
          } as const;
        }
      }
      if (chunk === undefined) return { accepted: false } as const;
    }
  } catch {
    // Node destroys a connection it cannot parse, which resets the stream.
    return { accepted: false } as const;
  }
}

/** The shared request parser's reading of the same bytes. */
function sharedReads(bytes: Uint8Array) {
  const parser = createHttpRequestParser({});
  try {
    let read:
      | {
          accepted: true;
          method: string;
          target: string;
          headers: ReadonlyArray<readonly [string, string]>;
          body: Array<number>;
        }
      | undefined;
    for (const event of parser.push(bytes)) {
      if (event.type === "head") {
        read = { accepted: true, ...event.head, body: [] };
      } else if (event.type === "body") {
        read?.body.push(...event.data);
      } else if (event.type === "complete" && read !== undefined) {
        const { method, target, headers, body } = read;
        return { accepted: true, method, target, headers, body } as const;
      }
    }
    return { accepted: false } as const;
  } catch {
    return { accepted: false } as const;
  }
}

const latin1 = (text: string) => Uint8Array.from(text, (char) => char.charCodeAt(0));
const at = "POST /test/capture HTTP/1.1\r\nHost: h\r\n";

// Each row is one framing or syntax rule, written the way a smuggler would.
const corpus: ReadonlyArray<readonly [string, string]> = [
  ["no body", "GET /test/capture HTTP/1.1\r\nHost: h\r\n\r\n"],
  ["a content-length body", `${at}Content-Length: 5\r\n\r\nhello`],
  ["a content-length with leading zeros", `${at}Content-Length: 005\r\n\r\nhello`],
  [
    "a chunked body with extensions and a trailer",
    `${at}Transfer-Encoding: chunked\r\n\r\n5;a=b\r\nhello\r\nA;q="x y"\r\n0123456789\r\n0\r\nX-T: 1\r\n\r\n`,
  ],
  ["upper-case hex sizes", `${at}Transfer-Encoding: chunked\r\n\r\nA\r\n0123456789\r\n0\r\n\r\n`],
  ["obs-text and tabs in a value", `${at}X-Name: café\tau lait\r\nContent-Length: 0\r\n\r\n`],
  ["repeated fields", `${at}X-A: 1\r\nX-A: 2\r\nContent-Length: 0\r\n\r\n`],
  ["an absolute-form target", "GET http://h/test/capture HTTP/1.1\r\nHost: h\r\n\r\n"],
  ["HTTP/1.0 without a Host", "GET /test/capture HTTP/1.0\r\n\r\n"],
  [
    "content-length with transfer-encoding",
    `${at}Content-Length: 5\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n`,
  ],
  [
    "transfer-encoding with content-length",
    `${at}Transfer-Encoding: chunked\r\nContent-Length: 5\r\n\r\n0\r\n\r\n`,
  ],
  ["two equal content-lengths", `${at}Content-Length: 5\r\nContent-Length: 5\r\n\r\nhello`],
  ["two different content-lengths", `${at}Content-Length: 5\r\nContent-Length: 6\r\n\r\nhello!`],
  ["a content-length list", `${at}Content-Length: 5, 5\r\n\r\nhello`],
  ["a signed content-length", `${at}Content-Length: +5\r\n\r\nhello`],
  ["gzip then chunked", `${at}Transfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n`],
  ["chunked then gzip", `${at}Transfer-Encoding: chunked, gzip\r\n\r\n0\r\n\r\n`],
  ["chunked twice", `${at}Transfer-Encoding: chunked, chunked\r\n\r\n0\r\n\r\n`],
  ["identity", `${at}Transfer-Encoding: identity\r\nContent-Length: 0\r\n\r\n`],
  [
    "transfer-encoding in HTTP/1.0",
    "POST /test/capture HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
  ],
  ["an obs-fold", `${at}X-A: one\r\n two\r\nContent-Length: 0\r\n\r\n`],
  ["whitespace before a colon", `${at}Content-Length : 5\r\n\r\nhello`],
  ["a bare LF ending a field", `${at}X-A: 1\nContent-Length: 0\r\n\r\n`],
  ["a bare LF ending the head", `${at}Content-Length: 0\n\n`],
  ["a bare CR in a value", `${at}X-A: 1\r2\r\nContent-Length: 0\r\n\r\n`],
  ["a NUL in a value", `${at}X-A: 1\u00002\r\nContent-Length: 0\r\n\r\n`],
  ["a field name that is not a token", `${at}X(A): 1\r\nContent-Length: 0\r\n\r\n`],
  ["no Host", "GET /test/capture HTTP/1.1\r\n\r\n"],
  ["two Hosts", "GET /test/capture HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n"],
  ["a leading empty line", "\r\nGET /test/capture HTTP/1.1\r\nHost: h\r\n\r\n"],
  [
    "a chunk not followed by CRLF",
    `${at}Transfer-Encoding: chunked\r\n\r\n5\r\nhelloX\r\n0\r\n\r\n`,
  ],
  ["a chunk size with 0x", `${at}Transfer-Encoding: chunked\r\n\r\n0x5\r\nhello\r\n0\r\n\r\n`],
  [
    "a chunk size led by a space",
    `${at}Transfer-Encoding: chunked\r\n\r\n 5\r\nhello\r\n0\r\n\r\n`,
  ],
  ["a bare LF after a chunk size", `${at}Transfer-Encoding: chunked\r\n\r\n5\nhello\r\n0\r\n\r\n`],
  ["a folded trailer", `${at}Transfer-Encoding: chunked\r\n\r\n0\r\nX-T: 1\r\n 2\r\n\r\n`],
  ["a method that is not a token", "G(T /test/capture HTTP/1.1\r\nHost: h\r\n\r\n"],
  ["a lower-case version", "GET /test/capture http/1.1\r\nHost: h\r\n\r\n"],
];

// Requests Node reads but the shared parser refuses, each a framing it will not guess at: TE in
// HTTP/1.0 (RFC 9112 section 6.1 calls the framing faulty), a coding before chunked, a second
// Host, and a leading empty line. A row moving into or out of this list is a change in agreement.
const STRICTER = [
  "transfer-encoding in HTTP/1.0",
  "gzip then chunked",
  "two Hosts",
  "a leading empty line",
];

it.effect(
  "every request the shared parser accepts, the server's own listener reads the same way",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { channel } = yield* machine;
        const stricter: Array<string> = [];
        for (const [name, text] of corpus) {
          const bytes = latin1(text);
          const node = yield* Effect.promise(() => nodeReads(channel, bytes));
          const shared = sharedReads(bytes);
          if (shared.accepted) {
            // No request the client side reads one way may reach the server read another.
            expect({ name, ...node }).toEqual({ name, ...shared });
          } else if (node.accepted) {
            stricter.push(name);
          }
        }
        expect(stricter.toSorted()).toEqual(STRICTER.toSorted());
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("requests the client builds reach the server's listener exactly as sent", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { channel } = yield* machine;
      const origin = meshOriginFor("abcdefghijklmnopqrstuvwxyz234567");
      // Past one stream window, so the body rides on credit the listener grants as it reads.
      const big = new Uint8Array(600 * 1024).map((_, index) => index & 0xff);
      const bodies: ReadonlyArray<Uint8Array | AsyncIterable<Uint8Array> | undefined> = [
        undefined,
        encoder.encode("hello"),
        big,
        (async function* () {
          yield encoder.encode("chunk one, ");
          yield big;
        })(),
      ];
      const expected = [
        EMPTY,
        encoder.encode("hello"),
        big,
        Uint8Array.from([...encoder.encode("chunk one, "), ...big]),
      ];
      for (const [index, body] of bodies.entries()) {
        const response = yield* Effect.promise(() =>
          sendMeshHttpRequest(streamOn(channel), {
            method: body === undefined ? "GET" : "PUT",
            url: `${origin}/test/capture?n=${index}`,
            headers: [
              ["x-name", "café"],
              ["x-a", "1"],
              ["x-a", "2"],
            ],
            ...(body === undefined ? {} : { body }),
          }),
        );
        expect(response.status).toBe(200);
        const text = yield* Effect.promise(async () => {
          let all = "";
          for await (const chunk of response.body) all += decoder.decode(chunk, { stream: true });
          return all;
        });
        const read: { method: string; url: string; headers: Array<string>; body: string } =
          JSON.parse(text);
        expect(read.method).toBe(body === undefined ? "GET" : "PUT");
        expect(read.url).toBe(`/test/capture?n=${index}`);
        expect(read.headers.slice(0, 8)).toEqual([
          "host",
          "abcdefghijklmnopqrstuvwxyz234567.t3-mesh.invalid",
          "x-name",
          "café",
          "x-a",
          "1",
          "x-a",
          "2",
        ]);
        expect(Result.getOrThrow(Base64.decode(read.body))).toEqual(expected[index]);
      }
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

/** What Node's own client makes of a route over TCP, to compare with the shared client's reading. */
const nodeGet = (url: string, method: string) =>
  new Promise<{ status: number; body: string }>((resolve, reject) => {
    const request = NodeHttp.request(url, { method, agent: false }, (response) => {
      let body = "";
      response.on("data", (chunk: Uint8Array) => (body += decoder.decode(chunk, { stream: true })));
      response.on("end", () => resolve({ status: response.statusCode ?? 0, body }));
    });
    request.on("error", reject);
    request.end();
  });

it.effect("the client reads every shape of the server's responses as Node's own client does", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { url, channel } = yield* machine;
      for (const [method, path] of [
        ["GET", "/test/stream"],
        ["GET", "/test/empty"],
        ["GET", "/test/not-modified"],
        ["HEAD", "/test/capture"],
        ["GET", "/.well-known/t3/environment"],
        ["GET", "/no/such/route"],
      ] as const) {
        const reference = yield* Effect.promise(() => nodeGet(`${url}${path}`, method));
        const shared = yield* Effect.promise(async () => {
          const response = await sendMeshHttpRequest(streamOn(channel), {
            method,
            url: `${meshOriginFor("abcdefghijklmnopqrstuvwxyz234567")}${path}`,
          });
          let body = "";
          for await (const chunk of response.body) body += decoder.decode(chunk, { stream: true });
          return { status: response.status, body };
        });
        expect({ path, ...shared }).toEqual({ path, ...reference });
      }
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "the WebSocket client holds a conversation with the server's own upgrade inside a channel",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { channel } = yield* machine;
        const url = `${meshOriginFor("abcdefghijklmnopqrstuvwxyz234567")}/test/ws`;
        const events = yield* Effect.promise(async () => {
          const socket = await connectMeshWebSocket(streamOn(channel), {
            url,
            random,
            fragmentBytes: 1000,
          });
          const seen: Array<unknown> = [];
          await socket.send("hello");
          seen.push(await socket.receive());
          await socket.send(Uint8Array.of(0, 1, 255));
          seen.push(await socket.receive());
          // Fragmented on the way out, past a stream window, and whole on the way back.
          const large = "y".repeat(300 * 1024);
          await socket.send(large);
          const echoed = await socket.receive();
          seen.push(echoed.type === "text" ? echoed.data === large : echoed);
          await socket.ping(Uint8Array.of(7));
          seen.push(await socket.receive());
          seen.push(await socket.close(1000, "done"));
          return seen;
        });
        expect(events).toEqual([
          { type: "text", data: "hello" },
          { type: "binary", data: Uint8Array.of(0, 1, 255) },
          true,
          { type: "pong", data: Uint8Array.of(7) },
          { type: "close", code: 1000, reason: "done", clean: true },
        ]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("the server's upgrade closes with 1002 on a client frame sent without a mask", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const { channel } = yield* machine;
      const url = `${meshOriginFor("abcdefghijklmnopqrstuvwxyz234567")}/test/ws`;
      const closed = yield* Effect.promise(async () => {
        const stream = streamOn(channel);
        const socket = await connectMeshWebSocket(stream, { url, random });
        // The client always masks, so the unmasked frame goes underneath it, on its stream.
        await stream.write(
          encodeWebSocketFrame({ fin: true, opcode: "text", payload: encoder.encode("x") }),
        );
        return socket.receive();
      });
      expect(closed).toMatchObject({ type: "close", code: 1002 });
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
