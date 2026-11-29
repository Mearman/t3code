import { describe, expect, it } from "@effect/vitest";
import * as Schema from "effect/Schema";

import { MeshByteStreamError, meshByteStream, prependByteStream } from "./byteStream.ts";
import { meshChannelPair, readAll } from "./meshStreams.testkit.ts";
import { MESH_STREAM_WINDOW_BYTES } from "./mux.ts";

const WINDOW = MESH_STREAM_WINDOW_BYTES;
const isMeshByteStreamError = Schema.is(MeshByteStreamError);
const bytes = (...values: Array<number>) => Uint8Array.from(values);

const reasonOf = (promise: Promise<unknown>) =>
  promise.then(
    () => "no error",
    (error: unknown) => (isMeshByteStreamError(error) ? error.reason : error),
  );

describe("a mesh stream as a byte stream", () => {
  it("carries bytes both ways and reports each end", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    await stream.write(bytes(1, 2, 3));
    await stream.end();
    const far = await link.accepted();
    expect([...(await readAll(far))]).toEqual([1, 2, 3]);
    await far.write(bytes(4));
    await far.end();
    expect([...(await readAll(stream))]).toEqual([4]);
  });

  it("never sends past the stream's credit, and sends the rest as the reader takes bytes", async () => {
    let arrived = 0;
    let consume: ((count: number) => void) | undefined;
    const link = meshChannelPair({
      accept: (streamId) => {
        consume = (count) => link.responder.consume(streamId, count);
        return {
          data: (data) => {
            arrived += data.length;
          },
          end: () => {},
          reset: () => {},
          credit: () => {},
        };
      },
    });
    const { stream } = link.open();
    let written = false;
    const write = stream.write(new Uint8Array(3 * WINDOW)).then(() => {
      written = true;
    });
    await link.drain();
    expect(arrived).toBe(WINDOW);
    expect(written).toBe(false);
    // Each window granted lets exactly one more window through.
    consume?.(WINDOW);
    await link.drain();
    expect(arrived).toBe(2 * WINDOW);
    expect(written).toBe(false);
    consume?.(WINDOW);
    await write;
    expect(arrived).toBe(3 * WINDOW);
  });

  it("grants the peer credit only for bytes a read has taken", async () => {
    const link = meshChannelPair();
    const { stream, streamId } = link.open();
    const far = await link.accepted();
    const sent = far.write(new Uint8Array(2 * WINDOW));
    await link.drain();
    // The far side has written its whole window and waits: nothing here has been read.
    expect(link.responder.credit(streamId)).toBe(0);
    await link.drain();
    expect(link.responder.credit(streamId)).toBe(0);
    // Reading is what earns it more, until all of it has come.
    let taken = 0;
    while (taken < 2 * WINDOW) taken += (await stream.read())?.length ?? 0;
    await sent;
    expect(taken).toBe(2 * WINDOW);
  });

  it("resets the stream with cancel and fails what is pending here", async () => {
    const resets: Array<string> = [];
    const link = meshChannelPair({
      accept: () => ({
        data: () => {},
        end: () => {},
        reset: (code) => resets.push(code),
        credit: () => {},
      }),
    });
    const { stream } = link.open();
    await stream.write(bytes(1));
    const pending = reasonOf(stream.read());
    stream.reset();
    expect(await pending).toBe("reset");
    expect(await reasonOf(stream.write(bytes(2)))).toBe("reset");
    await link.drain();
    expect(resets).toEqual(["cancel"]);
  });

  it("fails a pending read and later writes when the peer resets", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    await stream.write(bytes(1));
    const far = await link.accepted();
    const pending = reasonOf(stream.read());
    far.reset();
    expect(await pending).toBe("reset_by_peer");
    expect(await reasonOf(stream.write(bytes(2)))).toBe("reset_by_peer");
  });

  it("fails a write waiting for credit when the channel closes", async () => {
    const link = meshChannelPair({
      accept: () => ({ data: () => {}, end: () => {}, reset: () => {}, credit: () => {} }),
    });
    const { stream } = link.open();
    const write = reasonOf(stream.write(new Uint8Array(WINDOW + 1)));
    await link.drain();
    link.initiator.close();
    expect(await write).toBe("reset_by_peer");
  });

  it("ends only after earlier writes are out, and refuses writes after", async () => {
    let consume: ((count: number) => void) | undefined;
    const events: Array<string> = [];
    const link = meshChannelPair({
      accept: (streamId) => {
        consume = (count) => link.responder.consume(streamId, count);
        return {
          data: (data) => events.push(`data ${data.length}`),
          end: () => events.push("end"),
          reset: () => {},
          credit: () => {},
        };
      },
    });
    const { stream } = link.open();
    const write = stream.write(new Uint8Array(WINDOW + 5));
    const ended = stream.end();
    expect(await reasonOf(stream.write(bytes(1)))).toBe("invalid_use");
    await link.drain();
    expect(events.includes("end")).toBe(false);
    consume?.(WINDOW);
    await write;
    await ended;
    await link.drain();
    expect(events.at(-1)).toBe("end");
  });

  it("resets the channel stream once attached when it was reset before", async () => {
    const resets: Array<string> = [];
    const link = meshChannelPair({
      accept: () => ({
        data: () => {},
        end: () => {},
        reset: (code) => resets.push(code),
        credit: () => {},
      }),
    });
    const opened = meshByteStream(link.initiator);
    opened.stream.reset();
    opened.attach(link.initiator.open("http", new Uint8Array(0), opened.handlers));
    await link.drain();
    expect(resets).toEqual(["cancel"]);
  });

  it("refuses a second read while one is pending", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    void stream.read();
    expect(await reasonOf(stream.read())).toBe("invalid_use");
  });

  it("reads bytes put in front first", async () => {
    const link = meshChannelPair();
    const { stream } = link.open();
    await stream.write(bytes(9));
    const far = prependByteStream(bytes(7, 8), await link.accepted());
    expect([...((await far.read()) ?? [])]).toEqual([7, 8]);
    expect([...((await far.read()) ?? [])]).toEqual([9]);
  });
});
