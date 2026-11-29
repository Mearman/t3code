import * as Schema from "effect/Schema";

import { type ByteStream, MeshByteStreamError, prependByteStream } from "./byteStream.ts";
import {
  buildHttpRequestHead,
  createHttpResponseParser,
  encodeHttpChunk,
  HTTP_LAST_CHUNK,
  type HttpBodyFraming,
  type HttpHeaders,
  type HttpParseEvent,
  type HttpResponseHead,
  MeshHttpError,
} from "./http1.ts";

/** The part of `AbortSignal` the client reads, so it needs no DOM or Node types. */
export interface MeshAbortSignal {
  readonly aborted: boolean;
  addEventListener(type: "abort", listener: () => void): void;
  removeEventListener(type: "abort", listener: () => void): void;
}

export interface MeshHttpRequest {
  readonly method: string;
  /** An absolute `http:` or `https:` URL: its host goes as `Host`, its path and query as the target. */
  readonly url: string;
  /** End-to-end fields only: the client owns `host`, framing and the hop-by-hop fields. */
  readonly headers?: HttpHeaders;
  /** Bytes go with a content-length; an iterable goes chunked, as it yields. */
  readonly body?: Uint8Array | AsyncIterable<Uint8Array>;
  /** Aborting resets the stream and fails the request, or its body if the head has come. */
  readonly signal?: MeshAbortSignal;
  /** Bounds the response body, in place of the parser's default bound. */
  readonly maxBodyBytes?: number;
}

export interface MeshHttpResponse extends HttpResponseHead {
  /**
   * The body as it arrives, once. Taking chunks is what lets the server send more; leaving before the end resets the stream. Throws `MeshHttpError` when the body breaks its framing (the stream is reset), is cut short (`truncated`), is aborted or its stream fails.
   */
  readonly body: AsyncIterable<Uint8Array>;
  /** The trailer fields of a chunked body, once the body has been read to its end. */
  readonly trailers: () => HttpHeaders;
}

export type MeshHttpUpgrade =
  | {
      readonly upgraded: true;
      readonly head: HttpResponseHead;
      /** The raw stream in the new protocol, starting with any bytes that came with the 101. */
      readonly stream: ByteStream;
    }
  | { readonly upgraded: false; readonly response: MeshHttpResponse };

// Fields that describe this connection rather than the request (RFC 9110 section 7.6.1), plus the framing fields: the client sets them from the request and never lets a caller choose them.
const CLIENT_FIELDS = new Set([
  "connection",
  "keep-alive",
  "proxy-connection",
  "te",
  "trailer",
  "upgrade",
  "host",
  "content-length",
  "transfer-encoding",
]);
const isMeshHttpError = Schema.is(MeshHttpError);
const isMeshByteStreamError = Schema.is(MeshByteStreamError);
const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/u;
const EMPTY = new Uint8Array(0);

const invalidInput = (detail: string) => new MeshHttpError({ reason: "invalid_input", detail });

function targetOf(url: string): { readonly host: string; readonly target: string } {
  const parsed = URL.parse(url);
  if (parsed === null) throw invalidInput("The URL does not parse.");
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw invalidInput("The URL is not http or https.");
  }
  if (parsed.username !== "" || parsed.password !== "") {
    throw invalidInput("The URL carries credentials.");
  }
  return { host: parsed.host, target: `${parsed.pathname}${parsed.search}` };
}

function checkHeaders(headers: HttpHeaders) {
  for (const [name] of headers) {
    if (CLIENT_FIELDS.has(name.toLowerCase())) {
      throw invalidInput(`The ${name.toLowerCase()} field is the client's to set.`);
    }
  }
}

/**
 * One request and its response over `stream`, which carries nothing else. Resolves at the response head; the body follows in `body`. A malformed response resets the stream; so does aborting.
 */
export function sendMeshHttpRequest(
  stream: ByteStream,
  request: MeshHttpRequest,
): Promise<MeshHttpResponse> {
  return exchange(stream, request, undefined).then((outcome) => outcome.response);
}

/**
 * Asks for `protocol` with a GET upgrade. A 101 hands back the raw stream, as the relay and the WebSocket client need; any other answer is an ordinary response.
 */
export function upgradeMeshHttp(
  stream: ByteStream,
  request: Omit<MeshHttpRequest, "method" | "body"> & { readonly protocol: string },
): Promise<MeshHttpUpgrade> {
  if (!TOKEN.test(request.protocol)) {
    return Promise.reject(invalidInput("The upgrade protocol is not a token."));
  }
  return exchange(stream, { ...request, method: "GET" }, request.protocol);
}

const aborted = () => new MeshHttpError({ reason: "aborted", detail: "The request was aborted." });

// The response parser refuses a 101 unless an upgrade was asked for, so without one only an
// ordinary response comes back.
function exchange(
  stream: ByteStream,
  request: MeshHttpRequest,
  upgrade: undefined,
): Promise<Extract<MeshHttpUpgrade, { upgraded: false }>>;
function exchange(
  stream: ByteStream,
  request: MeshHttpRequest,
  upgrade: string,
): Promise<MeshHttpUpgrade>;
async function exchange(
  stream: ByteStream,
  request: MeshHttpRequest,
  upgrade: string | undefined,
): Promise<MeshHttpUpgrade> {
  const headers = request.headers ?? [];
  const { body } = request;
  // Everything a caller can get wrong is refused before a byte goes out.
  const { host, target } = targetOf(request.url);
  checkHeaders(headers);
  if (body !== undefined && (request.method === "GET" || request.method === "HEAD")) {
    throw invalidInput(`A ${request.method} request has no body.`);
  }
  const framing: HttpBodyFraming =
    body === undefined
      ? { type: "none" }
      : body instanceof Uint8Array
        ? { type: "length", length: body.length }
        : { type: "chunked" };
  const head = buildHttpRequestHead({
    method: request.method,
    target,
    host,
    headers: [
      ...headers,
      // The stream carries this one request, so the server ends it once the response is out.
      ...(upgrade === undefined
        ? [["connection", "close"] as const]
        : ([
            ["connection", "Upgrade"],
            ["upgrade", upgrade],
          ] as const)),
    ],
    framing,
  });

  const parser = createHttpResponseParser({
    requestMethod: request.method,
    upgradeRequested: upgrade !== undefined,
    ...(request.maxBodyBytes === undefined ? {} : { maxBodyBytes: request.maxBodyBytes }),
  });
  const queue: Array<HttpParseEvent<HttpResponseHead>> = [];
  let failure: MeshHttpError | undefined;
  let finished = false;
  const signal = request.signal;

  /** Resets the stream once, and makes every later step fail with `error`. */
  const fail = (error: MeshHttpError) => {
    if (failure === undefined) failure = error;
    if (!finished) {
      finished = true;
      signal?.removeEventListener("abort", onAbort);
      stream.reset();
    }
    return failure;
  };
  const onAbort = () => {
    fail(aborted());
  };
  const settled = () => {
    finished = true;
    signal?.removeEventListener("abort", onAbort);
  };
  const asHttpError = (error: unknown): MeshHttpError => {
    if (failure !== undefined) return failure;
    if (isMeshHttpError(error)) return error;
    return new MeshHttpError({
      reason: "stream_failed",
      detail: isMeshByteStreamError(error) ? error.message : String(error),
    });
  };

  if (signal?.aborted === true) throw fail(aborted());
  signal?.addEventListener("abort", onAbort);

  /** The next thing the response said, reading from the stream as needed. */
  const next = async (): Promise<HttpParseEvent<HttpResponseHead>> => {
    while (true) {
      if (failure !== undefined) throw failure;
      const event = queue.shift();
      if (event !== undefined) return event;
      try {
        const chunk = await stream.read();
        if (failure !== undefined) throw failure;
        queue.push(...(chunk === undefined ? parser.finish() : parser.push(chunk)));
        if (chunk === undefined && queue.length === 0) {
          throw new MeshHttpError({ reason: "truncated", detail: "The stream ended." });
        }
      } catch (error) {
        throw fail(asHttpError(error));
      }
    }
  };

  // A failed write needs nothing of its own: the stream failed, so the next read reports it,
  // after whatever of the response had already arrived.
  const sending = (async () => {
    if (body === undefined || body instanceof Uint8Array) {
      await stream.write(body === undefined ? head : concat(head, body));
      return;
    }
    await stream.write(head);
    for await (const chunk of body) {
      if (failure !== undefined) return;
      if (chunk.length > 0) await stream.write(encodeHttpChunk(chunk));
    }
    await stream.write(HTTP_LAST_CHUNK);
  })().catch(() => {});

  /** After a whole response and request: end this side, and reset if the server sends more. */
  const release = () => {
    if (finished) return;
    settled();
    void (async () => {
      try {
        await stream.end();
        if (queue.some((event) => event.type === "rest") || (await stream.read()) !== undefined) {
          stream.reset();
        }
      } catch {
        // The stream is already gone, which is all an extra byte would have made it.
      }
    })();
  };

  let responseHead: HttpResponseHead | undefined;
  while (responseHead === undefined) {
    const event = await next();
    if (event.type === "head") responseHead = event.head;
  }
  const finalHead = responseHead;

  if (finalHead.status === 101) {
    await sending;
    const rest: Array<Uint8Array> = [];
    for (const event of queue.splice(0)) if (event.type === "rest") rest.push(event.data);
    settled();
    return {
      upgraded: true,
      head: finalHead,
      stream: prependByteStream(rest.reduce(concat, EMPTY), stream),
    };
  }

  let trailers: HttpHeaders = [];
  let complete = false;
  let taken = false;
  const completed = (event: Extract<HttpParseEvent, { type: "complete" }>) => {
    complete = true;
    trailers = event.trailers;
    return sending.then(release);
  };
  // A response with no body (HEAD, 204, 304) is whole at its head, read or not.
  const first = queue[0];
  if (first?.type === "complete") {
    queue.shift();
    void completed(first);
  }
  const response: MeshHttpResponse = {
    ...finalHead,
    trailers: () => trailers,
    body: {
      async *[Symbol.asyncIterator]() {
        if (taken) throw invalidInput("The body is read once.");
        taken = true;
        // A response with no body completed at its head.
        if (complete) return;
        try {
          while (true) {
            const event = await next();
            if (event.type === "body") {
              if (event.data.length > 0) yield event.data;
            } else if (event.type === "complete") {
              await completed(event);
              return;
            }
          }
        } finally {
          // Leaving early abandons the rest of the body, which only a reset stops.
          if (!complete)
            fail(new MeshHttpError({ reason: "aborted", detail: "The body was abandoned." }));
        }
      },
    },
  };
  return { upgraded: false, response };
}

function concat(left: Uint8Array, right: Uint8Array): Uint8Array {
  if (left.length === 0) return right;
  const out = new Uint8Array(left.length + right.length);
  out.set(left);
  out.set(right, left.length);
  return out;
}
