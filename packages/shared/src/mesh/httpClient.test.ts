import { describe, expect, it } from "@effect/vitest";
import * as Schema from "effect/Schema";

import { type ByteStream, MeshByteStreamError } from "./byteStream.ts";
import { createHttpRequestParser, type HttpRequestHead, MeshHttpError } from "./http1.ts";
import { type MeshHttpResponse, sendMeshHttpRequest, upgradeMeshHttp } from "./httpClient.ts";
import { meshChannelPair, readAll } from "./meshStreams.testkit.ts";
import { MESH_STREAM_WINDOW_BYTES } from "./mux.ts";
import { meshOriginFor } from "./origin.ts";

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const FINGERPRINT = "abcdefghijklmnopqrstuvwxyz234567";
const ORIGIN = meshOriginFor(FINGERPRINT);
const isMeshHttpError = Schema.is(MeshHttpError);
const isMeshByteStreamError = Schema.is(MeshByteStreamError);

const reasonOf = (promise: Promise<unknown>) =>
  promise.then(
    () => "no error",
    (error: unknown) =>
      isMeshHttpError(error) || isMeshByteStreamError(error) ? error.reason : error,
  );

/** What the server end read: the request head and its whole body. */
async function readRequest(stream: ByteStream) {
  const parser = createHttpRequestParser({});
  let head: HttpRequestHead | undefined;
  const body: Array<number> = [];
  while (true) {
    const chunk = await stream.read();
    const events = chunk === undefined ? parser.finish() : parser.push(chunk);
    for (const event of events) {
      if (event.type === "head") head = event.head;
      if (event.type === "body") body.push(...event.data);
      if (event.type === "complete" && head !== undefined) {
        return { head, body: decoder.decode(Uint8Array.from(body)) };
      }
    }
    if (chunk === undefined) throw new Error("the request never completed");
  }
}

/** The request head alone, for a request whose body may never finish. */
async function readHead(stream: ByteStream) {
  const parser = createHttpRequestParser({});
  while (true) {
    const chunk = await stream.read();
    if (chunk === undefined) throw new Error("no request head");
    for (const event of parser.push(chunk)) if (event.type === "head") return event.head;
  }
}

/** Writes `text` to `stream` one byte per write, so the client sees every split. */
async function writeBytewise(stream: ByteStream, text: string) {
  for (const byte of encoder.encode(text)) await stream.write(Uint8Array.of(byte));
}

async function bodyText(response: MeshHttpResponse) {
  let text = "";
  for await (const chunk of response.body) text += decoder.decode(chunk, { stream: true });
  return text;
}

/** Whether the server end saw the stream reset, or an end. */
async function farOutcome(stream: ByteStream) {
  try {
    await readAll(stream);
    return "ended";
  } catch (error) {
    return isMeshByteStreamError(error) ? error.reason : error;
  }
}

describe("sending HTTP/1.1 requests over a byte stream", () => {
  it("names the mesh origin's host, sends no body for GET and ends cleanly", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const responding = (async () => {
      const far = await link.accepted();
      const request = await readRequest(far);
      await far.write(encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nhi"));
      await far.end();
      return { request, outcome: await farOutcome(far) };
    })();
    const response = await sendMeshHttpRequest(stream, {
      method: "GET",
      url: `${ORIGIN}/api/thing?x=1#fragment`,
      headers: [["authorization", "Bearer t"]],
    });
    expect(response.status).toBe(200);
    expect(await bodyText(response)).toBe("hi");
    const served = await responding;
    expect(served.request.head).toEqual({
      version: "1.1",
      method: "GET",
      target: "/api/thing?x=1",
      headers: [
        ["host", `${FINGERPRINT}.t3-mesh.invalid`],
        ["authorization", "Bearer t"],
        ["connection", "close"],
      ],
    });
    expect(served.request.body).toBe("");
    expect(served.outcome).toBe("ended");
  });

  it("sends bytes with content-length and an iterable chunked, past one window of credit", async () => {
    const big = "x".repeat(3 * MESH_STREAM_WINDOW_BYTES + 7);
    for (const body of [
      encoder.encode(big),
      (async function* () {
        yield encoder.encode(big.slice(0, 10));
        yield new Uint8Array(0);
        yield encoder.encode(big.slice(10));
      })(),
    ]) {
      const link = meshChannelPair();
      const { stream } = link.open();
      const responding = (async () => {
        const far = await link.accepted();
        const request = await readRequest(far);
        await far.write(encoder.encode("HTTP/1.1 204 No Content\r\n\r\n"));
        await far.end();
        return request;
      })();
      const response = await sendMeshHttpRequest(stream, { method: "POST", url: ORIGIN, body });
      expect(response.status).toBe(204);
      const request = await responding;
      expect(request.body).toBe(big);
      expect(request.head.headers.map(([name]) => name)).toContain(
        body instanceof Uint8Array ? "content-length" : "transfer-encoding",
      );
    }
  });

  it.each([
    ["content-length", "GET", "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello", "hello"],
    [
      "chunked with trailers",
      "GET",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3;e=1\r\nhel\r\n2\r\nlo\r\n0\r\nX-T: 1\r\n\r\n",
      "hello",
    ],
    ["close-delimited", "GET", "HTTP/1.1 200 OK\r\n\r\nhello", "hello"],
    ["HEAD", "HEAD", "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n", ""],
    ["204", "GET", "HTTP/1.1 204 No Content\r\n\r\n", ""],
    ["304", "GET", "HTTP/1.1 304 Not Modified\r\nContent-Length: 5\r\n\r\n", ""],
    [
      "an interim 100",
      "GET",
      "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx",
      "x",
    ],
  ])("reads a %s response arriving a byte at a time", async (_name, method, raw, expected) => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void (async () => {
      const far = await link.accepted();
      await readRequest(far);
      await writeBytewise(far, raw);
      await far.end();
    })();
    const response = await sendMeshHttpRequest(stream, { method, url: ORIGIN });
    expect(await bodyText(response)).toBe(expected);
  });

  it("resets the stream when the response is malformed", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const outcome = (async () => {
      const far = await link.accepted();
      await readRequest(far);
      await far.write(
        encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 1\r\n\r\nx"),
      );
      return farOutcome(far);
    })();
    expect(await reasonOf(sendMeshHttpRequest(stream, { method: "GET", url: ORIGIN }))).toBe(
      "malformed",
    );
    expect(await outcome).toBe("reset_by_peer");
  });

  it("resets the stream when a body breaks its framing midway", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    let headRead: () => void = () => {};
    const headSeen = new Promise<void>((resolve) => (headRead = resolve));
    const outcome = (async () => {
      const far = await link.accepted();
      await readRequest(far);
      await far.write(encoder.encode("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"));
      // The violation comes after the client holds the head, so it surfaces in the body.
      await headSeen;
      await far.write(encoder.encode("2\r\nhiX"));
      return farOutcome(far);
    })();
    const response = await sendMeshHttpRequest(stream, { method: "GET", url: ORIGIN });
    headRead();
    expect(await reasonOf(bodyText(response))).toBe("malformed");
    expect(await outcome).toBe("reset_by_peer");
  });

  it("reports a body the server cut short as truncated", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void (async () => {
      const far = await link.accepted();
      await readRequest(far);
      await far.write(encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhi"));
      await far.end();
    })();
    const response = await sendMeshHttpRequest(stream, { method: "GET", url: ORIGIN });
    expect(await reasonOf(bodyText(response))).toBe("truncated");
  });

  it("aborts by resetting the stream with cancel, before the head and inside the body", async () => {
    for (const when of ["head", "body"] as const) {
      const link = meshChannelPair();
      const { stream } = link.open();
      const controller = new AbortController();
      const outcome = (async () => {
        const far = await link.accepted();
        await readRequest(far);
        if (when === "body") {
          await far.write(encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhi"));
        } else {
          controller.abort();
        }
        return farOutcome(far);
      })();
      const sending = sendMeshHttpRequest(stream, {
        method: "GET",
        url: ORIGIN,
        signal: controller.signal,
      });
      if (when === "head") {
        expect(await reasonOf(sending)).toBe("aborted");
      } else {
        const response = await sending;
        const iterator = response.body[Symbol.asyncIterator]();
        expect(decoder.decode((await iterator.next()).value)).toBe("hi");
        controller.abort();
        expect(await reasonOf(iterator.next())).toBe("aborted");
      }
      expect(await outcome).toBe("reset_by_peer");
    }
  });

  it("refuses a signal already aborted without sending anything", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const controller = new AbortController();
    controller.abort();
    expect(
      await reasonOf(
        sendMeshHttpRequest(stream, { method: "GET", url: ORIGIN, signal: controller.signal }),
      ),
    ).toBe("aborted");
    expect(await farOutcome(await link.accepted())).toBe("reset_by_peer");
  });

  it("resets the stream when the caller stops reading the body early", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const outcome = (async () => {
      const far = await link.accepted();
      await readRequest(far);
      await far.write(encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\nhi"));
      return farOutcome(far);
    })();
    const response = await sendMeshHttpRequest(stream, { method: "GET", url: ORIGIN });
    for await (const _chunk of response.body) break;
    expect(await outcome).toBe("reset_by_peer");
  });

  it("fails with stream_failed when the server resets the stream", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void (async () => {
      const far = await link.accepted();
      await readRequest(far);
      far.reset();
    })();
    expect(await reasonOf(sendMeshHttpRequest(stream, { method: "GET", url: ORIGIN }))).toBe(
      "stream_failed",
    );
  });

  it.each([
    ["a connection header", { headers: [["Connection", "keep-alive"]] }],
    ["an upgrade header", { headers: [["upgrade", "websocket"]] }],
    ["a keep-alive header", { headers: [["keep-alive", "timeout=5"]] }],
    ["a te header", { headers: [["te", "trailers"]] }],
    ["a host header", { headers: [["host", "elsewhere"]] }],
    ["a trailer header", { headers: [["trailer", "x-checksum"]] }],
    ["a URL that is not http", { url: "ftp://h/" }],
    ["a URL with credentials", { url: "http://user:pass@h/" }],
    ["a URL that does not parse", { url: "not a url" }],
    ["a body on GET", { body: encoder.encode("x") }],
  ] as const)("refuses %s before sending anything", async (_name, override) => {
    const link = meshChannelPair();
    const { stream } = link.open();
    expect(
      await reasonOf(sendMeshHttpRequest(stream, { method: "GET", url: ORIGIN, ...override })),
    ).toBe("invalid_input");
    await link.drain();
    // The stream is the caller's still: nothing went out on it.
    await stream.end();
    expect([...(await readAll(await link.accepted()))]).toEqual([]);
  });
});

describe("what a request carries", () => {
  it.each([
    [
      "no default http port",
      `http://${FINGERPRINT}.t3-mesh.invalid:80/a`,
      `${FINGERPRINT}.t3-mesh.invalid`,
    ],
    ["no default https port", "https://h.example:443/a", "h.example"],
    ["any other port", "http://h.example:8080/a", "h.example:8080"],
  ])("names the host with %s", async (_name, url, host) => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const served = (async () => {
      const far = await link.accepted();
      const request = await readRequest(far);
      await far.write(encoder.encode("HTTP/1.1 204 No Content\r\n\r\n"));
      await far.end();
      return request.head.headers.find(([name]) => name === "host")?.[1];
    })();
    await sendMeshHttpRequest(stream, { method: "GET", url });
    expect(await served).toBe(host);
  });

  it("resets the stream with cancel when a request is aborted", async () => {
    const resets: Array<string> = [];
    let arrived: () => void = () => {};
    const requestIn = new Promise<void>((resolve) => (arrived = resolve));
    const link = meshChannelPair({
      accept: () => ({
        data: () => arrived(),
        end: () => {},
        reset: (code) => resets.push(code),
        credit: () => {},
      }),
    });
    const { stream } = link.open();
    const controller = new AbortController();
    const sending = sendMeshHttpRequest(stream, {
      method: "GET",
      url: ORIGIN,
      signal: controller.signal,
    });
    await requestIn;
    controller.abort();
    expect(await reasonOf(sending)).toBe("aborted");
    await link.drain();
    expect(resets).toEqual(["cancel"]);
  });

  it("keeps no cookie: a Set-Cookie is only a header of its response, and the next request carries none", async () => {
    const link = meshChannelPair();
    const seen: Array<HttpRequestHead> = [];
    void (async () => {
      for (const answer of [
        "HTTP/1.1 200 OK\r\nSet-Cookie: session=secret; Path=/; HttpOnly\r\nContent-Length: 0\r\n\r\n",
        "HTTP/1.1 204 No Content\r\n\r\n",
      ]) {
        const far = await link.accepted();
        seen.push((await readRequest(far)).head);
        await far.write(encoder.encode(answer));
        await far.end();
      }
    })();
    const first = await sendMeshHttpRequest(link.open().stream, { method: "GET", url: ORIGIN });
    expect(first.headers).toContainEqual(["set-cookie", "session=secret; Path=/; HttpOnly"]);
    await sendMeshHttpRequest(link.open().stream, { method: "GET", url: ORIGIN });
    expect(seen.flatMap((head) => head.headers.map(([name]) => name))).not.toContain("cookie");
  });
});

describe("upgrading over a byte stream", () => {
  it("hands over the raw stream on a 101, with the bytes that came with it first", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const serving = (async () => {
      const far = await link.accepted();
      const request = await readRequest(far);
      await far.write(
        encoder.encode(
          "HTTP/1.1 101 Switching Protocols\r\nUpgrade: echo\r\nConnection: Upgrade\r\n\r\nearly",
        ),
      );
      const said = await far.read();
      await far.write(said ?? new Uint8Array(0));
      await far.end();
      return request.head;
    })();
    const upgraded = await upgradeMeshHttp(stream, {
      url: `${ORIGIN}/relay`,
      protocol: "echo",
      headers: [["x-a", "b"]],
    });
    if (!upgraded.upgraded) throw new Error("expected an upgrade");
    expect(upgraded.head.status).toBe(101);
    expect(decoder.decode(await upgraded.stream.read())).toBe("early");
    await upgraded.stream.write(encoder.encode("ping"));
    expect(decoder.decode(await readAll(upgraded.stream))).toBe("ping");
    expect((await serving).headers).toEqual([
      ["host", `${FINGERPRINT}.t3-mesh.invalid`],
      ["x-a", "b"],
      ["connection", "Upgrade"],
      ["upgrade", "echo"],
    ]);
  });

  it("returns an ordinary response when the server declines the upgrade", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void (async () => {
      const far = await link.accepted();
      await readRequest(far);
      await far.write(
        encoder.encode("HTTP/1.1 426 Upgrade Required\r\nContent-Length: 2\r\n\r\nno"),
      );
      await far.end();
    })();
    const upgraded = await upgradeMeshHttp(stream, { url: ORIGIN, protocol: "echo" });
    if (upgraded.upgraded) throw new Error("expected a refusal");
    expect(upgraded.response.status).toBe(426);
    expect(await bodyText(upgraded.response)).toBe("no");
  });

  it("refuses a protocol that is not a token", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    expect(await reasonOf(upgradeMeshHttp(stream, { url: ORIGIN, protocol: "a b" }))).toBe(
      "invalid_input",
    );
  });
});

/** An abort signal that counts the listeners on it, as the client's caller would hold. */
function countingSignal() {
  const listeners = new Set<() => void>();
  return {
    listeners,
    signal: {
      aborted: false,
      addEventListener: (_type: "abort", listener: () => void) => listeners.add(listener),
      removeEventListener: (_type: "abort", listener: () => void) => listeners.delete(listener),
    },
  };
}

describe("the client on failure and early-answer paths", () => {
  it("fails a request whose body source throws, and resets its stream", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const outcome = link.accepted().then(farOutcome);
    const sending = sendMeshHttpRequest(stream, {
      method: "POST",
      url: ORIGIN,
      body: (async function* () {
        yield encoder.encode("part");
        throw new Error("the body source failed");
      })(),
    });
    expect(await reasonOf(sending)).toBe("body_failed");
    expect(await outcome).toBe("reset_by_peer");
  });

  it("lets an early whole response be read while the upload is still unsent, and stops the upload", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const outcome = (async () => {
      const far = await link.accepted();
      // The server answers from the head alone and never reads the upload.
      await far.read();
      await far.write(encoder.encode("HTTP/1.1 413 Too Large\r\nContent-Length: 2\r\n\r\nno"));
      return farOutcome(far);
    })();
    const response = await sendMeshHttpRequest(stream, {
      method: "POST",
      url: ORIGIN,
      body: new Uint8Array(4 * MESH_STREAM_WINDOW_BYTES),
    });
    expect({ status: response.status, body: await bodyText(response) }).toEqual({
      status: 413,
      body: "no",
    });
    expect(await outcome).toBe("reset_by_peer");
  });

  it("refuses a 101 that names another protocol, and resets the stream", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const outcome = (async () => {
      const far = await link.accepted();
      await readRequest(far);
      await far.write(
        encoder.encode(
          "HTTP/1.1 101 Switching Protocols\r\nUpgrade: other\r\nConnection: Upgrade\r\n\r\n",
        ),
      );
      return farOutcome(far);
    })();
    expect(await reasonOf(upgradeMeshHttp(stream, { url: ORIGIN, protocol: "echo" }))).toBe(
      "malformed",
    );
    expect(await outcome).toBe("reset_by_peer");
  });

  it("resets the stream when bytes follow a whole response, instead of ending it", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    const outcome = (async () => {
      const far = await link.accepted();
      await readRequest(far);
      await far.write(
        encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nxHTTP/1.1 200 OK\r\n"),
      );
      return farOutcome(far);
    })();
    const response = await sendMeshHttpRequest(stream, { method: "GET", url: ORIGIN });
    expect(await bodyText(response)).toBe("x");
    expect(await outcome).toBe("reset_by_peer");
  });

  it("takes its abort listener off the signal once the response is read, or cancelled", async () => {
    for (const ending of ["read", "cancel"] as const) {
      const link = meshChannelPair();
      const { stream } = link.open();
      const outcome = (async () => {
        const far = await link.accepted();
        await readRequest(far);
        await far.write(encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n"));
        if (ending === "read") {
          await far.write(encoder.encode("hi"));
          await far.end();
        }
        return farOutcome(far);
      })();
      const { listeners, signal } = countingSignal();
      const response = await sendMeshHttpRequest(stream, { method: "GET", url: ORIGIN, signal });
      expect(listeners.size).toBe(1);
      if (ending === "read") expect(await bodyText(response)).toBe("hi");
      else response.cancel();
      expect(listeners.size).toBe(0);
      expect(await outcome).toBe(ending === "read" ? "ended" : "reset_by_peer");
    }
  });

  it("refuses a body bound that is not a whole number before sending anything", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    expect(
      await reasonOf(
        sendMeshHttpRequest(stream, { method: "GET", url: ORIGIN, maxBodyBytes: Number.NaN }),
      ),
    ).toBe("invalid_input");
    await stream.end();
    expect([...(await readAll(await link.accepted()))]).toEqual([]);
  });

  it("writes the body it was given as it is, after the head", async () => {
    const written: Array<Uint8Array> = [];
    const body = new Uint8Array(1024).fill(1);
    let answer: () => void = () => {};
    // The response comes once head and body are both written.
    const answered = new Promise<void>((resolve) => (answer = resolve));
    let reads = 0;
    const stream: ByteStream = {
      read: async () => {
        reads += 1;
        if (reads > 1) return undefined;
        await answered;
        return encoder.encode("HTTP/1.1 204 No Content\r\n\r\n");
      },
      write: (data) => {
        written.push(data);
        if (written.length === 2) answer();
        return Promise.resolve();
      },
      end: () => Promise.resolve(),
      reset: () => {},
    };
    await sendMeshHttpRequest(stream, { method: "PUT", url: ORIGIN, body });
    expect(written[1]).toBe(body);
  });
});

describe("upgrades and uploads, at their edges", () => {
  const answer101 = (upgrade: string) =>
    encoder.encode(
      `HTTP/1.1 101 Switching Protocols\r\nUpgrade: ${upgrade}\r\nConnection: Upgrade\r\n\r\n`,
    );

  it("hands over a 101 whose Upgrade names the protocol in another case, and lets go of the signal", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void (async () => {
      const far = await link.accepted();
      await readRequest(far);
      await far.write(answer101("ECHO"));
    })();
    const { listeners, signal } = countingSignal();
    const upgraded = await upgradeMeshHttp(stream, { url: ORIGIN, protocol: "echo", signal });
    expect(upgraded.upgraded).toBe(true);
    expect(listeners.size).toBe(0);
  });

  it.each(["echo, other", "other, echo"])(
    "refuses a 101 whose Upgrade is %s, more than the one asked for",
    async (upgrade) => {
      const link = meshChannelPair();
      const { stream } = link.open();
      const outcome = (async () => {
        const far = await link.accepted();
        await readRequest(far);
        await far.write(answer101(upgrade));
        return farOutcome(far);
      })();
      expect(await reasonOf(upgradeMeshHttp(stream, { url: ORIGIN, protocol: "echo" }))).toBe(
        "malformed",
      );
      expect(await outcome).toBe("reset_by_peer");
    },
  );

  it.each(["a whole response", "an abort"] as const)(
    "finalises the caller's body source when %s arrives while it is still producing",
    async (how) => {
      const link = meshChannelPair();
      const { stream } = link.open();
      let finalise: () => void = () => {};
      const finalised = new Promise<void>((resolve) => (finalise = resolve));
      let release: () => void = () => {};
      const held = new Promise<void>((resolve) => (release = resolve));
      const controller = new AbortController();
      const result = (async () => {
        const response = await sendMeshHttpRequest(stream, {
          method: "POST",
          url: ORIGIN,
          signal: controller.signal,
          body: (async function* () {
            try {
              yield encoder.encode("a");
              await held;
              yield encoder.encode("b");
              yield encoder.encode("c");
            } finally {
              finalise();
            }
          })(),
        });
        await bodyText(response);
      })().catch(() => {});
      const far = await link.accepted();
      await readHead(far);
      if (how === "an abort") controller.abort();
      else await far.write(encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"));
      await result;
      // The source yields again only after the exchange is over; the client must then end it.
      release();
      await finalised;
    },
  );
});

/** A body source that counts how often it is pulled and finalised; `gate` holds its second pull. */
function countingSource(plan: "pending" | "finite" | "throws" | "endless", gate: Promise<void>) {
  const counts = { next: 0, return: 0 };
  let index = 0;
  const iterator: AsyncIterator<Uint8Array> = {
    async next() {
      counts.next += 1;
      index += 1;
      if (plan === "throws" && index === 2) throw new Error("source broke");
      if (plan === "finite" && index > 2) return { done: true, value: undefined };
      if (plan === "pending" && index === 2) await gate;
      return { done: false, value: encoder.encode("x".repeat(plan === "endless" ? 32 * 1024 : 1)) };
    },
    async return() {
      counts.return += 1;
      return { done: true, value: undefined };
    },
  };
  return { counts, body: { [Symbol.asyncIterator]: () => iterator } };
}

describe("the request body source's life", () => {
  it.each([
    ["a response while a pull is pending", "pending", "respond", 1],
    ["an abort while a pull is pending", "pending", "abort", 1],
    ["a reset by the server mid-upload", "endless", "reset", 1],
    ["a response before all of an endless upload", "endless", "respond", 1],
    ["a source that ran out", "finite", "read", 0],
    ["a source that threw", "throws", "read", 0],
  ] as const)("is finalised exactly as needed after %s", async (_name, plan, how, finalised) => {
    const link = meshChannelPair();
    const { stream } = link.open();
    let open: () => void = () => {};
    const gate = new Promise<void>((resolve) => (open = resolve));
    const { counts, body } = countingSource(plan, gate);
    const controller = new AbortController();
    const result = (async () => {
      const response = await sendMeshHttpRequest(stream, {
        method: "POST",
        url: ORIGIN,
        signal: controller.signal,
        body,
      });
      await bodyText(response);
    })().catch(() => {});
    const far = await link.accepted();
    await readHead(far);
    if (how === "abort") controller.abort();
    else if (how === "reset") far.reset();
    else if (how === "respond")
      await far.write(encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"));
    else {
      // Read to the last chunk, or the reset a throwing source causes, then answer.
      try {
        let seen = "";
        while (!seen.endsWith("0\r\n\r\n")) {
          const chunk = await far.read();
          if (chunk === undefined) break;
          seen += decoder.decode(chunk);
        }
        await far.write(encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"));
        await far.end();
      } catch {
        // The client reset the stream.
      }
    }
    await result;
    const pullsWhenSettled = counts.next;
    open();
    await link.drain();
    await link.drain();
    expect(counts.return).toBe(finalised);
    // Once the exchange has settled, the source is never pulled again.
    expect(counts.next).toBe(pullsWhenSettled);
  });
});

describe("the body source when no read is pending", () => {
  it("is finalised when the server resets after a response head the caller has not read", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    let finalise: () => void = () => {};
    const finalised = new Promise<void>((resolve) => (finalise = resolve));
    const response = sendMeshHttpRequest(stream, {
      method: "POST",
      url: ORIGIN,
      body: (async function* () {
        try {
          while (true) yield new Uint8Array(32 * 1024);
        } finally {
          finalise();
        }
      })(),
    });
    const far = await link.accepted();
    await readHead(far);
    await far.write(encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\n"));
    // The caller holds the head and does not read the body, so nothing is reading the stream.
    expect((await response).status).toBe(200);
    far.reset();
    await finalised;
  });
});

describe("pulling the body source", () => {
  it("never pulls the source once the exchange has settled", async () => {
    let settled = false;
    let pullsAfter = 0;
    let read = 0;
    // A stream whose writes are taken at once and whose first read is a whole response, so the exchange settles while the upload is between pulls.
    const stream: ByteStream = {
      read: async () => {
        read += 1;
        return read === 1
          ? encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
          : undefined;
      },
      write: () => Promise.resolve(),
      // The client ends or resets its stream at the moment the exchange settles.
      end: () => {
        settled = true;
        return Promise.resolve();
      },
      reset: () => {
        settled = true;
      },
    };
    const response = await sendMeshHttpRequest(stream, {
      method: "POST",
      url: ORIGIN,
      body: {
        [Symbol.asyncIterator]: () => ({
          next: async () => {
            if (settled) pullsAfter += 1;
            return { done: false, value: new Uint8Array(1) };
          },
          return: async () => ({ done: true, value: undefined }),
        }),
      },
    });
    expect(settled).toBe(true);
    expect(response.status).toBe(200);
    await bodyText(response);
    for (let turn = 0; turn < 16; turn += 1) await Promise.resolve();
    expect(pullsAfter).toBe(0);
  });

  it("never writes a chunk the source produced after the exchange settled", async () => {
    let settled = false;
    let writesAfter = 0;
    let read = 0;
    let release: () => void = () => {};
    const held = new Promise<void>((resolve) => (release = resolve));
    const stream: ByteStream = {
      read: async () => {
        read += 1;
        return read === 1
          ? encoder.encode("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
          : undefined;
      },
      write: () => {
        if (settled) writesAfter += 1;
        return Promise.resolve();
      },
      end: () => {
        settled = true;
        return Promise.resolve();
      },
      reset: () => {
        settled = true;
      },
    };
    let pulls = 0;
    const response = await sendMeshHttpRequest(stream, {
      method: "POST",
      url: ORIGIN,
      body: {
        [Symbol.asyncIterator]: () => ({
          next: async () => {
            pulls += 1;
            // The first pull is still producing when the exchange settles.
            await held;
            return { done: false, value: new Uint8Array(1) };
          },
          return: async () => ({ done: true, value: undefined }),
        }),
      },
    });
    expect(settled).toBe(true);
    await bodyText(response);
    release();
    for (let turn = 0; turn < 16; turn += 1) await Promise.resolve();
    expect({ pulls, writesAfter }).toEqual({ pulls: 1, writesAfter: 0 });
  });
});
