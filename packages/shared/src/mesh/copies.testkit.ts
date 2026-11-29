import * as Schema from "effect/Schema";
import { vi } from "vite-plus/test";

/** A run copied more than its limit; thrown at once, so a regression fails fast instead of exhausting memory. */
class CopyBoundPassed extends Schema.TaggedError<CopyBoundPassed>()("CopyBoundPassed", {
  limit: Schema.Number,
}) {}

/**
 * Bytes `run` copies through `Uint8Array` `set` and `slice`. Counted without keeping any argument or result, unlike a plain spy whose call records keep every view alive, so a run that copies far too much is not kept in memory by the count; past `limit` it throws.
 */
export function countCopies<T>(
  limit: number,
  run: () => T,
): { readonly result: T; readonly copied: number } {
  const set = Uint8Array.prototype.set;
  const slice = Uint8Array.prototype.slice;
  let copied = 0;
  const add = (bytes: number) => {
    copied += bytes;
    if (copied > limit) throw new CopyBoundPassed({ limit });
  };
  const setSpy = vi.spyOn(Uint8Array.prototype, "set").mockImplementation(function (
    this: Uint8Array,
    array: ArrayLike<number>,
    offset?: number,
  ) {
    // Call records would hold every source view; clearing them keeps nothing.
    setSpy.mockClear();
    add(array.length);
    set.call(this, array, offset);
  });
  const sliceSpy = vi.spyOn(Uint8Array.prototype, "slice").mockImplementation(function (
    this: Uint8Array,
    start?: number,
    end?: number,
  ) {
    const out = slice.call(this, start, end);
    sliceSpy.mockClear();
    add(out.length);
    return out;
  });
  try {
    return { result: run(), copied };
  } finally {
    setSpy.mockRestore();
    sliceSpy.mockRestore();
  }
}
