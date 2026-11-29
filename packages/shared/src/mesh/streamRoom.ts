import type { MeshChannel } from "./channel.ts";

/**
 * Waits for a channel with room for one more stream, so a request never meets the cap both ends share, and opens it there. `channel` is the caller's current channel for the route: it hands out a fresh one once the one it held has drained or closed, and it is asked again after every wake. `open` runs in the same turn that found the channel not `full`, so woken waiters cannot all take the same room; it must open the stream before it returns. Resolves with what `open` returned; rejects with the signal's reason once it aborts.
 */
export async function waitForMeshStream<A>(options: {
  readonly channel: () => Promise<MeshChannel>;
  readonly open: (channel: MeshChannel) => A;
  readonly signal?: AbortSignal;
}): Promise<A> {
  while (true) {
    options.signal?.throwIfAborted();
    const channel = await options.channel();
    options.signal?.throwIfAborted();
    if (!channel.full) return options.open(channel);
    await channel.whenStreamFreed(options.signal);
  }
}
