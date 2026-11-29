import * as Schema from "effect/Schema";

// HTTP/1.1 message syntax and framing (RFC 9112) for clients that run over a `ByteStream`. Parsing is strict where leniency lets two readers disagree on where a message ends (request smuggling, RFC 9112 section 11.2): every such case is refused, never repaired.

/** The start line and every header line together, as Node's default `--max-http-header-size`. */
export const HTTP_MAX_HEAD_BYTES = 16 * 1024;
/** Header (or trailer) lines one message may carry. */
export const HTTP_MAX_HEADER_COUNT = 100;
/** One chunk-size line with its extensions, CRLF included. */
export const HTTP_MAX_CHUNK_LINE_BYTES = 1024;
/** 1xx responses (other than 101) skipped before the final response. */
export const HTTP_MAX_INTERIM_RESPONSES = 8;
/** The body bound a parser applies unless the caller sets its own. */
const HTTP_DEFAULT_MAX_BODY_BYTES = 64 * 1024 * 1024;
// 13 hex digits are 52 bits, the largest a JavaScript number counts exactly; leading zeros aside.
const MAX_CHUNK_SIZE_DIGITS = 13;

const MeshHttpErrorReason = Schema.Literals([
  /** The peer's message breaks HTTP/1.1 syntax or framing; the stream must not be reused. */
  "malformed",
  /** A message exceeded one of the bounds above. */
  "too_large",
  /** The stream ended before the message did. */
  "truncated",
  /** A local call was refused; nothing was sent. */
  "invalid_input",
  /** The caller aborted the request; its stream was reset. */
  "aborted",
  /** The stream under the request was reset or failed. */
  "stream_failed",
  /** The caller's request body source threw; the stream was reset. */
  "body_failed",
]);
export type MeshHttpErrorReason = typeof MeshHttpErrorReason.Type;

/** A response's status line and fields, as the parser read them. */
const MeshHttpResponseHead = Schema.Struct({
  version: Schema.Literals(["1.0", "1.1"]),
  status: Schema.Number,
  reason: Schema.String,
  headers: Schema.Array(Schema.Tuple([Schema.String, Schema.String])),
});

/**
 * An HTTP/1.1 message could not be built, parsed or exchanged. `head` is set when the parser read a final response's status line and fields (any status but an interim 1xx) and then refused that response: the framing its fields declare (both framings, a repeated or over-bound content-length), its body (a malformed or over-bound chunk, a body past the bound) or a stream that ends inside it. The answer is known though its body cannot be read.
 */
export class MeshHttpError extends Schema.TaggedError<MeshHttpError>()("MeshHttpError", {
  reason: MeshHttpErrorReason,
  detail: Schema.String,
  head: Schema.optional(MeshHttpResponseHead),
}) {
  override get message(): string {
    return `${this.detail} (${this.reason})`;
  }
}

const isMeshHttpError = Schema.is(MeshHttpError);
const invalidInput = (detail: string) => new MeshHttpError({ reason: "invalid_input", detail });

/** `bound` as given, after checking it is a whole number of bytes. */
function checkByteBound(bound: number | undefined, fallback: number, name: string): number {
  if (bound === undefined) return fallback;
  if (!Number.isSafeInteger(bound) || bound < 0) {
    throw invalidInput(`${name} is a whole number of bytes.`);
  }
  return bound;
}

const malformed = (detail: string) => new MeshHttpError({ reason: "malformed", detail });
const tooLarge = (detail: string) => new MeshHttpError({ reason: "too_large", detail });

/** Header fields in order, names lower-cased, values as Latin-1 text with outer whitespace cut. */
export type HttpHeaders = ReadonlyArray<readonly [name: string, value: string]>;

/** Every value of the field `name` (lower case), in order. */
export function httpHeaderValues(headers: HttpHeaders, name: string): ReadonlyArray<string> {
  return headers.flatMap(([field, value]) => (field === name ? [value] : []));
}

export interface HttpRequestHead {
  readonly version: "1.0" | "1.1";
  readonly method: string;
  readonly target: string;
  readonly headers: HttpHeaders;
}

export interface HttpResponseHead {
  readonly version: "1.0" | "1.1";
  readonly status: number;
  readonly reason: string;
  readonly headers: HttpHeaders;
}

/** How a message's body is delimited. */
export type HttpBodyFraming =
  | { readonly type: "none" }
  | { readonly type: "length"; readonly length: number }
  | { readonly type: "chunked" };

const CR = 0x0d;
const LF = 0x0a;
const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/u;
// A field value's characters: HTAB, SP, VCHAR and obs-text (RFC 9110 section 5.5).
const FIELD_VALUE = /^[\t\x20-\x7e\x80-\xff]*$/u;
const ORIGIN_FORM = /^\/[\x21-\x7e]*$/u;
// A host and optional port: reg-name, IPv4 or a bracketed IPv6 literal, never userinfo or a path.
const AUTHORITY = /^(?:[A-Za-z0-9\-._~!$&'()*+,;=%]+|\[[0-9A-Fa-f:.]+\])(?::[0-9]{1,5})?$/u;
// Fields whose bytes decide where a message ends, which only the framing argument sets.
const FRAMING_FIELDS = new Set(["host", "content-length", "transfer-encoding"]);

function latin1Bytes(text: string): Uint8Array {
  const out = new Uint8Array(text.length);
  for (let index = 0; index < text.length; index += 1) out[index] = text.charCodeAt(index);
  return out;
}

function latin1Text(bytes: Uint8Array): string {
  let text = "";
  for (const byte of bytes) text += String.fromCharCode(byte);
  return text;
}

function checkFields(headers: HttpHeaders): Array<string> {
  return headers.map(([name, value]) => {
    if (!TOKEN.test(name))
      throw invalidInput(`The field name ${JSON.stringify(name)} is not a token.`);
    if (FRAMING_FIELDS.has(name.toLowerCase())) {
      throw invalidInput(
        `The ${name.toLowerCase()} field is set from the request, not by the caller.`,
      );
    }
    if (!FIELD_VALUE.test(value) || /^[\t ]|[\t ]$/u.test(value)) {
      throw invalidInput(`The value of ${name} has a character a field cannot carry.`);
    }
    return `${name.toLowerCase()}: ${value}\r\n`;
  });
}

function framingField(framing: HttpBodyFraming): string {
  switch (framing.type) {
    case "none":
      return "";
    case "length":
      if (!Number.isSafeInteger(framing.length) || framing.length < 0) {
        throw invalidInput("A content-length is a whole number of bytes.");
      }
      return `content-length: ${framing.length}\r\n`;
    case "chunked":
      return "transfer-encoding: chunked\r\n";
  }
}

/** The head of an HTTP/1.1 request in origin-form; the body follows as `framing` says. */
export function buildHttpRequestHead(input: {
  readonly method: string;
  /** The path and query, starting with `/`. */
  readonly target: string;
  /** Sent as `Host`: the authority the request is for. */
  readonly host: string;
  readonly headers: HttpHeaders;
  readonly framing: HttpBodyFraming;
}): Uint8Array {
  if (!TOKEN.test(input.method)) throw invalidInput("The method is not a token.");
  if (!ORIGIN_FORM.test(input.target)) throw invalidInput("The target is not an origin-form path.");
  if (!AUTHORITY.test(input.host)) throw invalidInput("The host is not an authority.");
  const fields = checkFields(input.headers);
  return latin1Bytes(
    `${input.method} ${input.target} HTTP/1.1\r\nhost: ${input.host}\r\n${fields.join("")}${framingField(input.framing)}\r\n`,
  );
}

const hasNoBody = (status: number) => status < 200 || status === 204 || status === 304;

/** The head of an HTTP/1.1 response; the body follows as `framing` says. The peer's side, as `createHttpRequestParser` is. */
export function buildHttpResponseHead(input: {
  readonly status: number;
  readonly reason: string;
  readonly headers: HttpHeaders;
  readonly framing: HttpBodyFraming;
}): Uint8Array {
  if (!Number.isInteger(input.status) || input.status < 100 || input.status > 599) {
    throw invalidInput("A status is a three-digit code from 100 to 599.");
  }
  if (hasNoBody(input.status) && input.framing.type !== "none") {
    throw invalidInput(`A ${input.status} response has no body.`);
  }
  if (!/^[\t\x20-\x7e\x80-\xff]*$/u.test(input.reason)) {
    throw invalidInput("The reason has a character a status line cannot carry.");
  }
  const fields = checkFields(input.headers);
  return latin1Bytes(
    `HTTP/1.1 ${input.status} ${input.reason}\r\n${fields.join("")}${framingField(input.framing)}\r\n`,
  );
}

/** The last chunk of a chunked body, with no trailers. */
export const HTTP_LAST_CHUNK: Uint8Array = latin1Bytes("0\r\n\r\n");

/** One chunk of a chunked body; an empty chunk is refused, since it would read as the last. */
export function encodeHttpChunk(data: Uint8Array): Uint8Array {
  if (data.length === 0) throw invalidInput("An empty chunk would end the body.");
  const size = latin1Bytes(`${data.length.toString(16)}\r\n`);
  const out = new Uint8Array(size.length + data.length + 2);
  out.set(size);
  out.set(data, size.length);
  out[out.length - 2] = CR;
  out[out.length - 1] = LF;
  return out;
}

export type HttpParseEvent<Head = HttpRequestHead | HttpResponseHead> =
  | { readonly type: "head"; readonly head: Head }
  | { readonly type: "body"; readonly data: Uint8Array }
  /** The message is whole. */
  | { readonly type: "complete"; readonly trailers: HttpHeaders }
  /** A 101 to an upgrade request: every later byte belongs to the new protocol. */
  | { readonly type: "upgrade" }
  /** Bytes after the message (or the upgrade), which the parser never reads. */
  | { readonly type: "rest"; readonly data: Uint8Array };

/**
 * Reads one message from bytes in any split. `push` returns what the bytes completed and throws `MeshHttpError` on a violation, after which the parser is spent; every byte after the message comes back as `rest`. `finish` reports the end of the stream, which completes a body delimited by it and is `truncated` anywhere else.
 */
export interface HttpMessageParser<Head = HttpRequestHead | HttpResponseHead> {
  push(bytes: Uint8Array): ReadonlyArray<HttpParseEvent<Head>>;
  finish(): ReadonlyArray<HttpParseEvent<Head>>;
}

/**
 * Collects CRLF-terminated lines until an empty one, refusing a bare CR or LF anywhere. It stores each byte once, so the work is linear in the bytes however they are split.
 */
function createLineBlock(limits: {
  readonly maxBytes: number;
  readonly maxLines: number;
  /** Whether the block may be empty (a trailer section) or needs a first line (a head). */
  readonly allowEmpty: boolean;
}) {
  const buffer = new Uint8Array(limits.maxBytes);
  let filled = 0;
  let lineStart = 0;
  const lines: Array<Uint8Array> = [];
  return {
    get started() {
      return filled > 0;
    },
    /** Consumes from `chunk` at `offset`; returns the offset after the block, or -1 for more. */
    push(chunk: Uint8Array, offset: number): number {
      for (const [at, byte] of chunk.subarray(offset).entries()) {
        const index = offset + at;
        const previous = filled > 0 ? buffer[filled - 1] : undefined;
        if (previous === CR && byte !== LF) throw malformed("A CR is not followed by LF.");
        if (byte === LF && previous !== CR) throw malformed("A line ends in LF without CR.");
        if (filled >= limits.maxBytes) throw tooLarge("The message head is too large.");
        buffer[filled] = byte;
        filled += 1;
        if (byte !== LF) continue;
        const line = buffer.subarray(lineStart, filled - 2);
        lineStart = filled;
        if (line.length > 0) {
          if (lines.length >= limits.maxLines) throw tooLarge("The message has too many fields.");
          lines.push(line);
          continue;
        }
        if (lines.length === 0 && !limits.allowEmpty) throw malformed("The start line is empty.");
        return index + 1;
      }
      return -1;
    },
    lines: () => lines.map(latin1Text),
  };
}

function parseField(line: string): readonly [string, string] {
  if (line.startsWith(" ") || line.startsWith("\t")) throw malformed("A field line is folded.");
  const colon = line.indexOf(":");
  const name = colon === -1 ? "" : line.slice(0, colon);
  if (!TOKEN.test(name))
    throw malformed("A field name is empty, has whitespace or is not a token.");
  const value = line.slice(colon + 1).replace(/^[\t ]+|[\t ]+$/gu, "");
  if (!FIELD_VALUE.test(value)) throw malformed(`The ${name} field has a control character.`);
  return [name.toLowerCase(), value];
}

type Framing =
  | { readonly type: "none" }
  | { readonly type: "length"; readonly length: number }
  | { readonly type: "chunked" }
  | { readonly type: "close" };

/**
 * The framing the fields declare, refusing every combination two readers could read apart: content-length with transfer-encoding, more than one content-length (equal or not), a length that is not plain digits, and any coding but a lone `chunked` (RFC 9112 section 6).
 */
function declaredFraming(
  headers: HttpHeaders,
  version: "1.0" | "1.1",
  maxBodyBytes: number,
): { readonly type: "length"; readonly length: number } | { readonly type: "chunked" } | undefined {
  const lengths = httpHeaderValues(headers, "content-length");
  const codings = httpHeaderValues(headers, "transfer-encoding");
  if (codings.length > 0 && lengths.length > 0) {
    throw malformed("The message has both content-length and transfer-encoding.");
  }
  if (codings.length > 0) {
    if (version === "1.0") throw malformed("An HTTP/1.0 message has transfer-encoding.");
    const list = codings
      .join(",")
      .split(",")
      .map((coding) => coding.replace(/^[\t ]+|[\t ]+$/gu, "").toLowerCase());
    if (list.length !== 1 || list[0] !== "chunked") {
      throw malformed("The only transfer coding read is a lone chunked.");
    }
    return { type: "chunked" };
  }
  const [text, ...more] = lengths;
  if (text === undefined) return undefined;
  if (more.length > 0) throw malformed("The message has more than one content-length.");
  if (!/^[0-9]+$/u.test(text)) throw malformed("The content-length is not a decimal number.");
  // Leading zeros count nothing; past 15 digits a number no longer counts bytes exactly.
  const digits = text.replace(/^0+(?=[0-9])/u, "");
  const length = digits.length > 15 ? Number.POSITIVE_INFINITY : Number(digits);
  if (length > maxBodyBytes) throw tooLarge("The content-length exceeds the body bound.");
  return { type: "length", length };
}

const RESPONSE_LINE = /^HTTP\/1\.([01]) ([1-5][0-9]{2})(?: ([\t\x20-\x7e\x80-\xff]*))?$/u;
const REQUEST_LINE = /^([!#$%&'*+\-.^_`|~0-9A-Za-z]+) ([\x21-\x7e]+) HTTP\/1\.([01])$/u;

interface ParsedHead<Head> {
  readonly head: Head;
  readonly framing: Framing;
  /** A 1xx other than 101: skipped, and the final response follows. */
  readonly interim: boolean;
  readonly upgrade: boolean;
}

/**
 * `carry` attaches the final head the parser has read to every refusal that follows it, which the response parser uses for `MeshHttpError.head`; the request parser's refusals carry nothing.
 */
function createParser<Head>(
  readHead: (lines: ReadonlyArray<string>) => ParsedHead<Head>,
  maxBodyBytes: number,
  carry: (error: MeshHttpError, head: Head) => MeshHttpError,
): HttpMessageParser<Head> {
  let block = createLineBlock({
    maxBytes: HTTP_MAX_HEAD_BYTES,
    maxLines: HTTP_MAX_HEADER_COUNT + 1,
    allowEmpty: false,
  });
  let interim = 0;
  let phase:
    | { readonly type: "head" }
    | { readonly type: "length"; remaining: number }
    | { readonly type: "close" }
    | { readonly type: "chunk-size"; readonly line: Array<number> }
    | { readonly type: "chunk-data"; remaining: number }
    | { readonly type: "chunk-end"; seen: number }
    | { readonly type: "trailers"; readonly block: ReturnType<typeof createLineBlock> }
    | { readonly type: "done" } = { type: "head" };
  let bodyBytes = 0;
  let failed = false;
  /** The final head read, once there is one: every later refusal is of the message it opens. */
  let answered: Head | undefined;

  const countBody = (length: number) => {
    bodyBytes += length;
    if (bodyBytes > maxBodyBytes) throw tooLarge("The body exceeds its bound.");
  };

  const startBody = (framing: Framing, events: Array<HttpParseEvent<Head>>) => {
    switch (framing.type) {
      case "none":
        return complete(events, []);
      case "length":
        if (framing.length === 0) return complete(events, []);
        phase = { type: "length", remaining: framing.length };
        return;
      case "close":
        phase = { type: "close" };
        return;
      case "chunked":
        phase = { type: "chunk-size", line: [] };
        return;
    }
  };

  const complete = (events: Array<HttpParseEvent<Head>>, trailers: HttpHeaders) => {
    phase = { type: "done" };
    events.push({ type: "complete", trailers });
  };

  const chunkSize = (line: Array<number>): number => {
    const text = latin1Text(Uint8Array.from(line));
    const match =
      /^([0-9A-Fa-f]+)((?:[\t ]*;[\t ]*[!#$%&'*+\-.^_`|~0-9A-Za-z]+(?:[\t ]*=[\t ]*(?:[!#$%&'*+\-.^_`|~0-9A-Za-z]+|"(?:[\t\x20\x21\x23-\x5b\x5d-\x7e\x80-\xff]|\\[\t\x20-\x7e\x80-\xff])*"))?)*)[\t ]*$/u.exec(
        text,
      );
    const digits = match?.[1];
    if (digits === undefined)
      throw malformed("A chunk-size line is not a hex size and extensions.");
    if (digits.replace(/^0+/u, "").length > MAX_CHUNK_SIZE_DIGITS) {
      throw tooLarge("A chunk size exceeds the body bound.");
    }
    return Number.parseInt(digits, 16);
  };

  const step = (chunk: Uint8Array): Array<HttpParseEvent<Head>> => {
    const events: Array<HttpParseEvent<Head>> = [];
    let offset = 0;
    while (offset < chunk.length || phase.type === "head") {
      switch (phase.type) {
        case "head": {
          const end = block.push(chunk, offset);
          if (end === -1) return events;
          offset = end;
          const parsed = readHead(block.lines());
          block = createLineBlock({
            maxBytes: HTTP_MAX_HEAD_BYTES,
            maxLines: HTTP_MAX_HEADER_COUNT + 1,
            allowEmpty: false,
          });
          if (parsed.interim) {
            interim += 1;
            if (interim > HTTP_MAX_INTERIM_RESPONSES) throw tooLarge("Too many interim responses.");
            continue;
          }
          answered = parsed.head;
          events.push({ type: "head", head: parsed.head });
          if (parsed.upgrade) {
            phase = { type: "done" };
            events.push({ type: "upgrade" });
          } else {
            startBody(parsed.framing, events);
          }
          continue;
        }
        case "length": {
          const take = Math.min(phase.remaining, chunk.length - offset);
          countBody(take);
          events.push({ type: "body", data: chunk.subarray(offset, offset + take) });
          offset += take;
          phase.remaining -= take;
          if (phase.remaining === 0) complete(events, []);
          continue;
        }
        case "close": {
          countBody(chunk.length - offset);
          events.push({ type: "body", data: chunk.subarray(offset) });
          return events;
        }
        case "chunk-size": {
          const byte = chunk.at(offset);
          if (byte === undefined) return events;
          offset += 1;
          const { line } = phase;
          const previous = line.at(-1);
          if (previous === CR && byte !== LF) throw malformed("A CR is not followed by LF.");
          if (byte === LF && previous !== CR) throw malformed("A chunk-size line ends in bare LF.");
          line.push(byte);
          if (line.length > HTTP_MAX_CHUNK_LINE_BYTES)
            throw tooLarge("A chunk-size line is too long.");
          if (byte !== LF) continue;
          const size = chunkSize(line.slice(0, -2));
          if (size === 0) {
            phase = {
              type: "trailers",
              block: createLineBlock({
                maxBytes: HTTP_MAX_HEAD_BYTES,
                maxLines: HTTP_MAX_HEADER_COUNT,
                allowEmpty: true,
              }),
            };
            continue;
          }
          countBody(size);
          phase = { type: "chunk-data", remaining: size };
          continue;
        }
        case "chunk-data": {
          const take = Math.min(phase.remaining, chunk.length - offset);
          events.push({ type: "body", data: chunk.subarray(offset, offset + take) });
          offset += take;
          phase.remaining -= take;
          if (phase.remaining === 0) phase = { type: "chunk-end", seen: 0 };
          continue;
        }
        case "chunk-end": {
          const byte = chunk.at(offset);
          if (byte === undefined) return events;
          offset += 1;
          if (byte !== (phase.seen === 0 ? CR : LF))
            throw malformed("A chunk's data is not followed by CRLF.");
          phase.seen += 1;
          if (phase.seen === 2) phase = { type: "chunk-size", line: [] };
          continue;
        }
        case "trailers": {
          const end = phase.block.push(chunk, offset);
          if (end === -1) return events;
          offset = end;
          complete(events, phase.block.lines().map(parseField));
          continue;
        }
        case "done":
          events.push({ type: "rest", data: chunk.subarray(offset) });
          return events;
      }
    }
    return events;
  };

  const guarded = <T>(run: () => T): T => {
    if (failed) throw invalidInput("The parser already refused this stream.");
    try {
      return run();
    } catch (error) {
      failed = true;
      throw answered !== undefined && isMeshHttpError(error) ? carry(error, answered) : error;
    }
  };

  return {
    push: (bytes) => guarded(() => step(bytes)),
    finish: () =>
      guarded(() => {
        if (phase.type === "done") return [];
        if (phase.type === "close") {
          phase = { type: "done" };
          return [{ type: "complete", trailers: [] }];
        }
        throw new MeshHttpError({
          reason: "truncated",
          detail:
            phase.type === "head" && !block.started
              ? "The stream ended before any message."
              : "The stream ended inside the message.",
        });
      }),
  };
}

/**
 * Reads the response to one request. `requestMethod` and `upgradeRequested` decide the framing
 * the status alone cannot: a HEAD response, 1xx, 204 and 304 end at their head (RFC 9112 section
 * 6.3), and a 101 is accepted only when an upgrade was asked for.
 */
export function createHttpResponseParser(options: {
  readonly requestMethod: string;
  readonly upgradeRequested: boolean;
  readonly maxBodyBytes?: number;
}): HttpMessageParser<HttpResponseHead> {
  const maxBodyBytes = checkByteBound(
    options.maxBodyBytes,
    HTTP_DEFAULT_MAX_BODY_BYTES,
    "maxBodyBytes",
  );
  const readHead = (lines: ReadonlyArray<string>): ParsedHead<HttpResponseHead> => {
    const [start, ...fieldLines] = lines;
    if (start === undefined) throw malformed("The message has no start line.");
    const match = RESPONSE_LINE.exec(start);
    if (match === null) throw malformed("The status line is not HTTP/1.x with a status code.");
    const version = match[1] === "0" ? "1.0" : "1.1";
    const status = Number(match[2]);
    const headers = fieldLines.map(parseField);
    const head = { version, status, reason: match[3] ?? "", headers } as const;
    const bodiless = status < 200 || options.requestMethod === "HEAD" || hasNoBody(status);
    // Validated for every response, so a conflicting pair is refused even where it is ignored; a response with no body names the entity's length, which the body bound never limits. A final response's refusal carries the head, which is sound even when its framing is not; an interim one is not the answer, so its refusal carries none.
    let declared: ReturnType<typeof declaredFraming>;
    try {
      declared = declaredFraming(
        headers,
        version,
        bodiless ? Number.POSITIVE_INFINITY : maxBodyBytes,
      );
    } catch (error) {
      if (!isMeshHttpError(error) || (status < 200 && status !== 101)) throw error;
      throw withHead(error, head);
    }
    if (status === 101) {
      if (!options.upgradeRequested) throw malformed("A 101 answered a request with no upgrade.");
      return { head, framing: { type: "none" }, interim: false, upgrade: true };
    }
    if (status < 200) return { head, framing: { type: "none" }, interim: true, upgrade: false };
    const framing: Framing = bodiless ? { type: "none" } : (declared ?? { type: "close" });
    return { head, framing, interim: false, upgrade: false };
  };
  return createParser(readHead, maxBodyBytes, withHead);
}

function withHead(error: MeshHttpError, head: HttpResponseHead): MeshHttpError {
  return new MeshHttpError({ reason: error.reason, detail: error.detail, head });
}

/**
 * Reads one request; what follows it comes back as `rest`. No client path runs it: it is the peer's side of the same framing rules, kept beside them so the fakes in tests and the differential corpus against Node's listener check the rules the response parser runs.
 */
export function createHttpRequestParser(options: {
  readonly maxBodyBytes?: number;
}): HttpMessageParser<HttpRequestHead> {
  const maxBodyBytes = checkByteBound(
    options.maxBodyBytes,
    HTTP_DEFAULT_MAX_BODY_BYTES,
    "maxBodyBytes",
  );
  const readHead = (lines: ReadonlyArray<string>): ParsedHead<HttpRequestHead> => {
    const [start, ...fieldLines] = lines;
    if (start === undefined) throw malformed("The message has no start line.");
    const match = REQUEST_LINE.exec(start);
    const method = match?.[1];
    const target = match?.[2];
    if (method === undefined || target === undefined) {
      throw malformed("The request line is not a method, a target and HTTP/1.x.");
    }
    const version = match?.[3] === "0" ? "1.0" : "1.1";
    const headers = fieldLines.map(parseField);
    // RFC 9112 section 3.2: an HTTP/1.1 request carries exactly one Host.
    const hosts = httpHeaderValues(headers, "host").length;
    if (hosts > 1 || (version === "1.1" && hosts === 0)) {
      throw malformed("An HTTP/1.1 request carries exactly one Host.");
    }
    const framing = declaredFraming(headers, version, maxBodyBytes) ?? { type: "none" };
    return { head: { version, method, target, headers }, framing, interim: false, upgrade: false };
  };
  return createParser(readHead, maxBodyBytes, (error) => error);
}
