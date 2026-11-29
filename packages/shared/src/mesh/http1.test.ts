import { describe, expect, it } from "@effect/vitest";
import * as Schema from "effect/Schema";
import { countCopies } from "./copies.testkit.ts";

import {
  buildHttpRequestHead,
  buildHttpResponseHead,
  createHttpRequestParser,
  createHttpResponseParser,
  encodeHttpChunk,
  HTTP_LAST_CHUNK,
  HTTP_MAX_CHUNK_LINE_BYTES,
  HTTP_MAX_HEAD_BYTES,
  HTTP_MAX_HEADER_COUNT,
  HTTP_MAX_INTERIM_RESPONSES,
  type HttpMessageParser,
  type HttpParseEvent,
  MeshHttpError,
} from "./http1.ts";

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const bytes = (text: string) => encoder.encode(text);
const latin1 = (text: string) => Uint8Array.from(text, (char) => char.charCodeAt(0));
const isMeshHttpError = Schema.is(MeshHttpError);
// Byte for byte, so a body cut inside a UTF-8 sequence reads the same at every split.
const text = (data: Uint8Array) => String.fromCharCode(...data);

const reasonOf = (run: () => unknown) => {
  try {
    run();
  } catch (error) {
    return isMeshHttpError(error) ? error.reason : error;
  }
  return "no error";
};

/** Everything a parser said about one message, with the body and rest gathered whole. */
interface Parsed {
  readonly heads: ReadonlyArray<unknown>;
  readonly body: string;
  readonly trailers: ReadonlyArray<readonly [string, string]> | undefined;
  readonly ending: "complete" | "upgrade" | "open";
  readonly rest: string;
}

function collect(events: ReadonlyArray<HttpParseEvent>, into: Array<HttpParseEvent>) {
  into.push(...events);
}

function summarise(events: ReadonlyArray<HttpParseEvent>): Parsed {
  const heads: Array<unknown> = [];
  let body = "";
  let trailers: ReadonlyArray<readonly [string, string]> | undefined;
  let ending: Parsed["ending"] = "open";
  let rest = "";
  for (const event of events) {
    if (event.type === "head") heads.push(event.head);
    else if (event.type === "body") body += text(event.data);
    else if (event.type === "complete") {
      ending = "complete";
      trailers = event.trailers;
    } else if (event.type === "upgrade") ending = "upgrade";
    else rest += text(event.data);
  }
  return { heads, body, trailers, ending, rest };
}

/** Feeds `input` cut at `cuts`, then ends the stream when `eof` is set. */
function feed(
  parser: HttpMessageParser,
  input: Uint8Array,
  cuts: ReadonlyArray<number>,
  eof: boolean,
) {
  const events: Array<HttpParseEvent> = [];
  let start = 0;
  for (const cut of [...cuts, input.length]) {
    collect(parser.push(input.subarray(start, cut)), events);
    start = cut;
  }
  if (eof) collect(parser.finish(), events);
  return summarise(events);
}

/** The parse of `input` whole, after asserting every split into two and into single bytes agrees. */
function everySplit(
  make: () => HttpMessageParser,
  input: Uint8Array,
  options: { readonly eof?: boolean } = {},
) {
  const eof = options.eof ?? false;
  const whole = feed(make(), input, [], eof);
  for (let cut = 0; cut <= input.length; cut += 1) {
    expect(feed(make(), input, [cut], eof)).toEqual(whole);
  }
  const single = Array.from({ length: input.length }, (_, index) => index);
  expect(feed(make(), input, single, eof)).toEqual(whole);
  return whole;
}

/** The reason a parser refuses `input`, whole and at every split; all must agree. */
function refusal(make: () => HttpMessageParser, input: Uint8Array, eof = false) {
  const whole = reasonOf(() => feed(make(), input, [], eof));
  for (let cut = 0; cut <= input.length; cut += 1) {
    expect(reasonOf(() => feed(make(), input, [cut], eof))).toEqual(whole);
  }
  return whole;
}

const response = (options: { readonly method?: string; readonly upgrade?: boolean } = {}) =>
  createHttpResponseParser({
    requestMethod: options.method ?? "GET",
    upgradeRequested: options.upgrade ?? false,
  });
const request = () => createHttpRequestParser({});

/** The status of the head a response parser's refusal of `input` carries, whole and at every split; all must agree. */
function refusedHeadStatus(input: Uint8Array, eof = false) {
  const statusOf = (cuts: ReadonlyArray<number>) => {
    try {
      feed(response(), input, cuts, eof);
    } catch (error) {
      return isMeshHttpError(error) ? (error.head?.status ?? "no head") : error;
    }
    return "no error";
  };
  const whole = statusOf([]);
  for (let cut = 0; cut <= input.length; cut += 1) expect(statusOf([cut])).toEqual(whole);
  return whole;
}

describe("the head a response parser's refusal carries", () => {
  it.each([
    [
      "both framings",
      "HTTP/1.1 503 Busy\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
      false,
    ],
    [
      "a chunk size that is not hex",
      "HTTP/1.1 503 Busy\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n",
      false,
    ],
    [
      "a chunk size past the body bound",
      "HTTP/1.1 503 Busy\r\nTransfer-Encoding: chunked\r\n\r\nffffffffffffffffff\r\n",
      false,
    ],
    [
      "a bare LF after a chunk's data",
      "HTTP/1.1 503 Busy\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\n",
      false,
    ],
    [
      "a stream that ends inside the body",
      "HTTP/1.1 503 Busy\r\nContent-Length: 5\r\n\r\nab",
      true,
    ],
  ])("carries a final response's head on %s", (_name, input, eof) => {
    expect(refusedHeadStatus(bytes(input), eof)).toBe(503);
  });

  it.each([
    [
      "a 100 with both framings",
      "HTTP/1.1 100 Continue\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
    ],
    [
      "a 103 with a repeated content-length",
      "HTTP/1.1 103 Early Hints\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n",
    ],
    ["a malformed field", "HTTP/1.1 503 Busy\r\nBad Field: x\r\n\r\n"],
  ])("carries no head on %s, which is not a final response the parser read", (_name, input) => {
    expect(refusedHeadStatus(bytes(input))).toBe("no head");
  });

  it("carries a 101's head when its framing is refused, as the final response the parser read", () => {
    const input = bytes(
      "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
    );
    const statusOf = (cuts: ReadonlyArray<number>) => {
      try {
        feed(response({ upgrade: true }), input, cuts, false);
      } catch (error) {
        return isMeshHttpError(error) ? (error.head?.status ?? "no head") : error;
      }
      return "no error";
    };
    for (let cut = 0; cut <= input.length; cut += 1) expect(statusOf([cut])).toBe(101);
  });

  it("carries no head for a refusal of the response after an interim one", () => {
    expect(
      refusedHeadStatus(
        bytes("HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 503 Busy\r\nBad Field: x\r\n\r\n"),
      ),
    ).toBe("no head");
  });
});

describe("building HTTP/1.1 requests", () => {
  it("writes the method, target, Host, the caller's headers and the framing header", () => {
    const head = buildHttpRequestHead({
      method: "POST",
      target: "/api/echo?x=1",
      host: "abc.t3-mesh.invalid",
      headers: [
        ["authorization", "Bearer token"],
        ["x-multi", "a"],
        ["x-multi", "b"],
      ],
      framing: { type: "length", length: 5 },
    });
    expect(decoder.decode(head)).toBe(
      "POST /api/echo?x=1 HTTP/1.1\r\nhost: abc.t3-mesh.invalid\r\nauthorization: Bearer token\r\nx-multi: a\r\nx-multi: b\r\ncontent-length: 5\r\n\r\n",
    );
    expect(
      decoder.decode(
        buildHttpRequestHead({
          method: "PUT",
          target: "/",
          host: "h",
          headers: [],
          framing: { type: "chunked" },
        }),
      ),
    ).toBe("PUT / HTTP/1.1\r\nhost: h\r\ntransfer-encoding: chunked\r\n\r\n");
    expect(
      decoder.decode(
        buildHttpRequestHead({
          method: "GET",
          target: "/",
          host: "h",
          headers: [],
          framing: { type: "none" },
        }),
      ),
    ).toBe("GET / HTTP/1.1\r\nhost: h\r\n\r\n");
  });

  it.each([
    ["a caller's Host", { headers: [["Host", "elsewhere"]] }],
    ["a caller's content-length", { headers: [["content-length", "1"]] }],
    ["a caller's transfer-encoding", { headers: [["Transfer-Encoding", "chunked"]] }],
    ["a CR in a value", { headers: [["x", "a\rb"]] }],
    ["a LF in a value", { headers: [["x", "a\nx-injected: 1"]] }],
    ["a NUL in a value", { headers: [["x", "a\u0000b"]] }],
    ["a value beyond Latin-1", { headers: [["x", "Ā"]] }],
    ["a value with outer whitespace", { headers: [["x", " a"]] }],
    ["a name that is not a token", { headers: [["x y", "a"]] }],
    ["an empty name", { headers: [["", "a"]] }],
    ["a method that is not a token", { method: "GE T" }],
    ["a target with a space", { target: "/a b" }],
    ["a target that is not origin-form", { target: "a" }],
    ["a host with a slash", { host: "h/x" }],
    ["an empty host", { host: "" }],
    ["a negative length", { framing: { type: "length", length: -1 } }],
    ["a fractional length", { framing: { type: "length", length: 1.5 } }],
  ] as const)("refuses %s", (_name, override) => {
    expect(
      reasonOf(() =>
        buildHttpRequestHead({
          method: "GET",
          target: "/",
          host: "h",
          headers: [],
          framing: { type: "none" },
          ...override,
        }),
      ),
    ).toBe("invalid_input");
  });

  it("frames chunks with their size in hex and ends with the last chunk", () => {
    expect(decoder.decode(encodeHttpChunk(bytes("x".repeat(26))))).toBe(
      `1a\r\n${"x".repeat(26)}\r\n`,
    );
    expect(decoder.decode(HTTP_LAST_CHUNK)).toBe("0\r\n\r\n");
    // An empty chunk would read as the last one.
    expect(reasonOf(() => encodeHttpChunk(new Uint8Array(0)))).toBe("invalid_input");
  });
});

describe("parsing HTTP/1.1 responses", () => {
  const ok = (headers: string, body = "") => bytes(`HTTP/1.1 200 OK\r\n${headers}\r\n${body}`);

  it("reads a content-length body at every split and leaves nothing over", () => {
    expect(everySplit(response, ok("Content-Length: 5\r\nX-A: b \r\n", "hello"))).toEqual({
      heads: [
        {
          version: "1.1",
          status: 200,
          reason: "OK",
          headers: [
            ["content-length", "5"],
            ["x-a", "b"],
          ],
        },
      ],
      body: "hello",
      trailers: [],
      ending: "complete",
      rest: "",
    });
  });

  it("reads a chunked body with extensions and trailers at every split", () => {
    const parsed = everySplit(
      response,
      ok(
        "Transfer-Encoding: chunked\r\n",
        '5;name=value;q="a b"\r\nhello\r\n1 ; x\r\n!\r\n0\r\nX-Checksum: 1\r\n\r\n',
      ),
    );
    expect(parsed.body).toBe("hello!");
    expect(parsed.trailers).toEqual([["x-checksum", "1"]]);
    expect(parsed.ending).toBe("complete");
  });

  it("reads a body that ends with the stream", () => {
    const parsed = everySplit(response, ok("", "all of it"), { eof: true });
    expect(parsed.body).toBe("all of it");
    expect(parsed.ending).toBe("complete");
    // Without the end of the stream the body is still open.
    expect(feed(response(), ok("", "all"), [], false).ending).toBe("open");
  });

  it.each([
    ["HEAD", "HEAD", 200, "Content-Length: 12\r\n"],
    ["a 204", "GET", 204, "Content-Length: 0\r\n"],
    ["a 304", "GET", 304, "Content-Length: 12\r\n"],
    ["a 304 that names chunked", "GET", 304, "Transfer-Encoding: chunked\r\n"],
  ])("reads %s as ending at its head", (_name, method, status, headers) => {
    const parsed = everySplit(
      () => response({ method }),
      bytes(`HTTP/1.1 ${status} X\r\n${headers}\r\n`),
    );
    expect(parsed.body).toBe("");
    expect(parsed.ending).toBe("complete");
  });

  it("hands over a 101 with the bytes after its head when an upgrade was asked for", () => {
    const parsed = everySplit(
      () => response({ upgrade: true }),
      latin1("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\r\n\u0081\u0002hi"),
    );
    expect(parsed.ending).toBe("upgrade");
    expect(parsed.rest).toBe("\u0081\u0002hi");
  });

  it("refuses a 101 nobody asked for", () => {
    expect(refusal(response, bytes("HTTP/1.1 101 Switching\r\nUpgrade: x\r\n\r\n"))).toBe(
      "malformed",
    );
  });

  it("skips interim responses, up to a bound", () => {
    const interim = "HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n";
    const parsed = everySplit(
      response,
      bytes(`HTTP/1.1 100 Continue\r\n\r\n${interim}HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\nx`),
    );
    expect(parsed.heads).toHaveLength(1);
    expect(parsed.body).toBe("x");
    expect(
      refusal(
        response,
        bytes(`${interim.repeat(HTTP_MAX_INTERIM_RESPONSES + 1)}HTTP/1.1 204 No\r\n\r\n`),
      ),
    ).toBe("too_large");
    expect(
      feed(
        response(),
        bytes(`${interim.repeat(HTTP_MAX_INTERIM_RESPONSES)}HTTP/1.1 204 No\r\n\r\n`),
        [],
        false,
      ).ending,
    ).toBe("complete");
  });

  it("returns what follows a complete response for the caller to judge", () => {
    expect(feed(response(), ok("Content-Length: 1\r\n", "xHTTP/1.1"), [], false).rest).toBe(
      "HTTP/1.1",
    );
  });

  it("reads header values as Latin-1 and keeps obs-text", () => {
    const parsed = feed(
      response(),
      latin1("HTTP/1.1 200 été\r\nX-Name: café\r\nContent-Length: 0\r\n\r\n"),
      [],
      false,
    );
    expect(parsed.heads).toEqual([
      {
        version: "1.1",
        status: 200,
        reason: "été",
        headers: [
          ["x-name", "café"],
          ["content-length", "0"],
        ],
      },
    ]);
  });

  it("accepts a status line without a reason, and HTTP/1.0 closing its body with the stream", () => {
    expect(feed(response(), bytes("HTTP/1.1 204\r\n\r\n"), [], false).ending).toBe("complete");
    expect(feed(response(), bytes("HTTP/1.0 200 OK\r\n\r\nold"), [], true).body).toBe("old");
  });

  // Each row is a framing or syntax rule; any one of them read leniently lets a peer smuggle.
  it.each([
    [
      "content-length and transfer-encoding together",
      "Content-Length: 3\r\nTransfer-Encoding: chunked\r\n",
    ],
    [
      "transfer-encoding and content-length together",
      "Transfer-Encoding: chunked\r\nContent-Length: 3\r\n",
    ],
    ["two equal content-lengths", "Content-Length: 3\r\nContent-Length: 3\r\n"],
    ["two different content-lengths", "Content-Length: 3\r\nContent-Length: 4\r\n"],
    ["a content-length list", "Content-Length: 3, 3\r\n"],
    ["a signed content-length", "Content-Length: +3\r\n"],
    ["a hex content-length", "Content-Length: 0x3\r\n"],
    ["an empty content-length", "Content-Length: \r\n"],
    ["a coding other than chunked", "Transfer-Encoding: gzip\r\n"],
    ["chunked not alone", "Transfer-Encoding: gzip, chunked\r\n"],
    ["chunked twice", "Transfer-Encoding: chunked, chunked\r\n"],
    ["chunked across two headers", "Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n"],
    ["identity", "Transfer-Encoding: identity\r\n"],
    ["an obs-fold", "X-A: one\r\n two\r\n"],
    ["a folded first header", " X-A: one\r\n"],
    ["a bare CR in a value", "X-A: a\rb\r\n"],
    ["a bare CR ending a line", "X-A: a\r\r\n"],
    ["a bare LF ending a line", "X-A: a\nX-B: b\r\n"],
    ["whitespace before the colon", "Content-Length : 3\r\n"],
    ["a tab before the colon", "Content-Length\t: 3\r\n"],
    ["no colon", "X-A\r\n"],
    ["an empty name", ": a\r\n"],
    ["a name that is not a token", "X(A): a\r\n"],
    ["a NUL in a value", "X-A: a\u0000b\r\n"],
    ["a DEL in a value", "X-A: a\u007fb\r\n"],
  ])("refuses %s", (_name, headers) => {
    expect(refusal(response, bytes(`HTTP/1.1 200 OK\r\n${headers}\r\nabc`))).toBe("malformed");
  });

  it.each([
    ["a two-digit status", "HTTP/1.1 20 OK"],
    ["a status of 600", "HTTP/1.1 600 OK"],
    ["another version", "HTTP/2.0 200 OK"],
    ["a lower-case version", "http/1.1 200 OK"],
    ["a version with junk", "HTTP/1.1x 200 OK"],
    ["two spaces after the version", "HTTP/1.1  200 OK"],
    ["a control character in the reason", "HTTP/1.1 200 O\u0001K"],
    ["an empty start line", ""],
  ])("refuses %s", (_name, line) => {
    expect(refusal(response, bytes(`${line}\r\nContent-Length: 0\r\n\r\n`))).toBe("malformed");
  });

  it("refuses transfer-encoding in an HTTP/1.0 response", () => {
    expect(
      refusal(response, bytes("HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n")),
    ).toBe("malformed");
  });

  it.each([
    ["a size that is not hex", "g\r\n"],
    ["a size with 0x", "0x5\r\nhello\r\n0\r\n\r\n"],
    ["a signed size", "+5\r\nhello\r\n0\r\n\r\n"],
    ["a size led by whitespace", " 5\r\nhello\r\n0\r\n\r\n"],
    ["no size", ";x\r\n"],
    ["data longer than its size", "3\r\nhello\r\n0\r\n\r\n"],
    ["a missing CRLF after data", "5\r\nhelloX0\r\n\r\n"],
    ["a bare LF after data", "5\r\nhello\n0\r\n\r\n"],
    ["a bare LF ending a size", "5\nhello\r\n0\r\n\r\n"],
    ["a bare CR in an extension", "5;a\rb\r\nhello\r\n0\r\n\r\n"],
    ["an extension name that is not a token", "5;(a)\r\nhello\r\n0\r\n\r\n"],
    ["an unterminated quoted extension", '5;a="b\r\nhello\r\n0\r\n\r\n'],
    ["a folded trailer", "0\r\nX-A: a\r\n b\r\n\r\n"],
    ["a bare LF in the trailers", "0\r\nX-A: a\n\r\n"],
  ])("refuses a chunked body with %s", (_name, body) => {
    expect(refusal(response, ok("Transfer-Encoding: chunked\r\n", body))).toBe("malformed");
  });

  it("bounds the head before its end arrives", () => {
    const long = bytes(`HTTP/1.1 200 OK\r\nX-A: ${"a".repeat(HTTP_MAX_HEAD_BYTES)}`);
    expect(reasonOf(() => response().push(long))).toBe("too_large");
    const fits = `HTTP/1.1 200 OK\r\nX-A: \r\n\r\n`;
    const exact = bytes(
      fits.replace("X-A: ", `X-A: ${"a".repeat(HTTP_MAX_HEAD_BYTES - fits.length)}`),
    );
    expect(exact.length).toBe(HTTP_MAX_HEAD_BYTES);
    expect(feed(response(), exact, [], true).ending).toBe("complete");
    const over = bytes(
      fits.replace("X-A: ", `X-A: ${"a".repeat(HTTP_MAX_HEAD_BYTES - fits.length + 1)}`),
    );
    expect(reasonOf(() => feed(response(), over, [], true))).toBe("too_large");
  });

  it("bounds the header count", () => {
    const headers = (count: number) => "X-A: a\r\n".repeat(count);
    expect(
      feed(response(), ok(`${headers(HTTP_MAX_HEADER_COUNT - 1)}Content-Length: 0\r\n`), [], false)
        .ending,
    ).toBe("complete");
    expect(refusal(response, ok(`${headers(HTTP_MAX_HEADER_COUNT)}Content-Length: 0\r\n`))).toBe(
      "too_large",
    );
  });

  it("bounds the body however it is framed", () => {
    const small = () =>
      createHttpResponseParser({ requestMethod: "GET", upgradeRequested: false, maxBodyBytes: 4 });
    expect(feed(small(), ok("Content-Length: 4\r\n", "abcd"), [], false).body).toBe("abcd");
    expect(refusal(small, ok("Content-Length: 5\r\n", "abcde"))).toBe("too_large");
    expect(
      refusal(small, ok("Transfer-Encoding: chunked\r\n", "3\r\nabc\r\n2\r\nde\r\n0\r\n\r\n")),
    ).toBe("too_large");
    expect(refusal(small, ok("", "abcde"), true)).toBe("too_large");
    // A content-length too long to be a safe integer is refused without arithmetic on it.
    expect(refusal(response, ok("Content-Length: 99999999999999999999\r\n"))).toBe("too_large");
    expect(refusal(response, ok("Transfer-Encoding: chunked\r\n", `${"f".repeat(17)}\r\n`))).toBe(
      "too_large",
    );
  });

  // A folded line or a bare CR would also fail the token or field-value check after it, so the message is what shows the framing rule itself fired.
  it("refuses an obs-fold, a bare CR and a bare LF by their own rule", () => {
    const detail = (text: string) => {
      try {
        response().push(bytes(text));
      } catch (error) {
        return isMeshHttpError(error) ? error.detail : error;
      }
      return "no error";
    };
    expect(detail("HTTP/1.1 200 OK\r\nX-A: one\r\n two\r\n\r\n")).toBe("A field line is folded.");
    expect(detail("HTTP/1.1 200 OK\r\nX-A: a\rb\r\n\r\n")).toBe("A CR is not followed by LF.");
    expect(detail("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\nhello")).toBe(
      "A chunk-size line ends in bare LF.",
    );
  });

  it("refuses a chunk size past 52 bits, which a number cannot count exactly, whatever the bound", () => {
    const unbounded = () =>
      createHttpResponseParser({
        requestMethod: "GET",
        upgradeRequested: false,
        maxBodyBytes: Number.MAX_SAFE_INTEGER,
      });
    const size = (digits: string) => ok("Transfer-Encoding: chunked\r\n", `${digits}\r\nx`);
    expect(refusal(unbounded, size(`1${"0".repeat(13)}`))).toBe("too_large");
    // Leading zeros count nothing.
    expect(feed(unbounded(), size(`${"0".repeat(20)}1`), [], false).body).toBe("x");
  });

  it("bounds a chunk-size line", () => {
    // "1;", the extension and CRLF make `length` bytes.
    const line = (length: number) => `1;${"a".repeat(length - 4)}\r\nx\r\n0\r\n\r\n`;
    expect(
      feed(
        response(),
        ok("Transfer-Encoding: chunked\r\n", line(HTTP_MAX_CHUNK_LINE_BYTES)),
        [],
        false,
      ).body,
    ).toBe("x");
    expect(
      refusal(response, ok("Transfer-Encoding: chunked\r\n", line(HTTP_MAX_CHUNK_LINE_BYTES + 1))),
    ).toBe("too_large");
  });

  it.each([
    ["in the head", "HTTP/1.1 200 OK\r\nContent-Len"],
    ["before the content-length is met", "HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhel"],
    ["inside a chunk", "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhel"],
    [
      "before the last chunk",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n",
    ],
    ["inside the trailers", "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX: a\r\n"],
    ["before anything", ""],
  ])("reports a stream that ends %s as truncated", (_name, text) => {
    expect(reasonOf(() => feed(response(), bytes(text), [], true))).toBe("truncated");
  });
});

describe("parsing HTTP/1.1 requests", () => {
  it("reads a request with a content-length body and hands back what follows it", () => {
    const parsed = everySplit(
      request,
      bytes("POST /a?b HTTP/1.1\r\nHost: h\r\nContent-Length: 2\r\n\r\nhiGET"),
    );
    expect(parsed.heads).toEqual([
      {
        version: "1.1",
        method: "POST",
        target: "/a?b",
        headers: [
          ["host", "h"],
          ["content-length", "2"],
        ],
      },
    ]);
    expect(parsed.body).toBe("hi");
    expect(parsed.rest).toBe("GET");
  });

  it("reads a chunked request and a request with no body", () => {
    expect(
      everySplit(
        request,
        bytes(
          "PUT / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nhi\r\n0\r\n\r\n",
        ),
      ).body,
    ).toBe("hi");
    expect(everySplit(request, bytes("GET / HTTP/1.1\r\nHost: h\r\n\r\n")).ending).toBe("complete");
  });

  it.each([
    ["no Host", "GET / HTTP/1.1\r\n\r\n"],
    ["two Hosts", "GET / HTTP/1.1\r\nHost: a\r\nHost: b\r\n\r\n"],
    [
      "content-length with transfer-encoding",
      "POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
    ],
    [
      "two content-lengths",
      "POST / HTTP/1.1\r\nHost: h\r\nContent-Length: 1\r\nContent-Length: 1\r\n\r\nx",
    ],
    [
      "a coding other than chunked",
      "POST / HTTP/1.1\r\nHost: h\r\nTransfer-Encoding: gzip\r\n\r\n",
    ],
    ["an obs-fold", "GET / HTTP/1.1\r\nHost: h\r\nX: a\r\n\tb\r\n\r\n"],
    ["a bare CR", "GET / HTTP/1.1\r\nHost: h\rX: a\r\n\r\n"],
    ["a method that is not a token", "G(T / HTTP/1.1\r\nHost: h\r\n\r\n"],
    ["a target with a control character", "GET /\u0001 HTTP/1.1\r\nHost: h\r\n\r\n"],
    ["a missing version", "GET /\r\nHost: h\r\n\r\n"],
    ["a leading empty line", "\r\nGET / HTTP/1.1\r\nHost: h\r\n\r\n"],
  ])("refuses %s", (_name, text) => {
    expect(refusal(request, bytes(text))).toBe("malformed");
  });
});

describe("building HTTP/1.1 responses", () => {
  it("writes a head the response parser reads back", () => {
    const head = buildHttpResponseHead({
      status: 201,
      reason: "Created",
      headers: [["x-a", "b"]],
      framing: { type: "length", length: 2 },
    });
    const parsed = feed(response(), Uint8Array.from([...head, ...bytes("hi")]), [], false);
    expect(parsed.heads).toEqual([
      {
        version: "1.1",
        status: 201,
        reason: "Created",
        headers: [
          ["x-a", "b"],
          ["content-length", "2"],
        ],
      },
    ]);
    expect(parsed.body).toBe("hi");
  });

  it.each([
    ["a status out of range", { status: 99 }],
    ["a body on a 204", { status: 204, framing: { type: "length", length: 1 } }],
    ["a body on a 304", { status: 304, framing: { type: "chunked" } }],
    ["a reason with a CR", { reason: "a\rb" }],
    ["a caller's content-length", { headers: [["content-length", "1"]] }],
  ] as const)("refuses %s", (_name, override) => {
    expect(
      reasonOf(() =>
        buildHttpResponseHead({
          status: 200,
          reason: "OK",
          headers: [],
          framing: { type: "none" },
          ...override,
        }),
      ),
    ).toBe("invalid_input");
  });
});

describe("framing edge cases a lenient reader gets wrong", () => {
  const ok = (headers: string, body = "") => bytes(`HTTP/1.1 200 OK\r\n${headers}\r\n${body}`);

  it.each([
    ["HEAD", 200],
    ["GET", 304],
  ])(
    "ends a %s %i at its head whatever content-length it names, past the body bound",
    (method, status) => {
      const parsed = feed(
        response({ method }),
        bytes(`HTTP/1.1 ${status} X\r\nContent-Length: 104857600\r\n\r\n`),
        [],
        false,
      );
      expect(parsed.ending).toBe("complete");
    },
  );

  it("reads only SP and HTAB as whitespace around a transfer coding", () => {
    expect(
      refusal(response, latin1("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked \r\n\r\n0\r\n\r\n")),
    ).toBe("malformed");
  });

  it("reads a content-length by its value, leading zeros and all", () => {
    expect(
      feed(response(), ok(`Content-Length: ${"0".repeat(16)}5\r\n`, "hello"), [], false).body,
    ).toBe("hello");
  });

  it("ends a chunked body at a last chunk that carries an extension", () => {
    expect(
      feed(
        response(),
        ok("Transfer-Encoding: chunked\r\n", "1\r\nx\r\n0;ext=1\r\n\r\n"),
        [],
        false,
      ),
    ).toMatchObject({
      body: "x",
      ending: "complete",
    });
  });

  it.each([Number.NaN, -1, 1.5, Number.POSITIVE_INFINITY])(
    "refuses a body bound of %d",
    (maxBodyBytes) => {
      expect(
        reasonOf(() =>
          createHttpResponseParser({ requestMethod: "GET", upgradeRequested: false, maxBodyBytes }),
        ),
      ).toBe("invalid_input");
      expect(reasonOf(() => createHttpRequestParser({ maxBodyBytes }))).toBe("invalid_input");
    },
  );

  it("hands a body over without copying it", () => {
    const body = new Uint8Array(64 * 1024).fill(7);
    const input = Uint8Array.from([
      ...bytes(`HTTP/1.1 200 OK\r\nContent-Length: ${body.length}\r\n\r\n`),
      ...body,
    ]);
    // Only the head is copied, into the line buffer.
    const { result: events } = countCopies(body.length - 1, () => response().push(input));
    expect(
      events
        .filter((event) => event.type === "body")
        .reduce((total, event) => total + (event.type === "body" ? event.data.length : 0), 0),
    ).toBe(body.length);
  });
});
