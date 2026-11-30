import type { MeshChannel } from "./channel.ts";
import { MeshProtocolError } from "./errors.ts";

/**
 * Opens a stream for a request on a channel with room, so it never meets the cap both ends share. `current` is the caller's channel for the route, if it holds one; whenever there is none, or it has closed or retired (as the initiator does on the responder's drain notice, after which the channel closes itself once empty), `fresh` is awaited for another. While the channel is `full` the request waits for one of its streams to go and checks again. `open` runs in the turn that found room, so woken waiters cannot all take one slot, and must open the stream before it returns. Resolves with what `open` returned; rejects with the signal's reason once it aborts, and with `channel_closed` if `fresh` gives a channel that takes no new streams, opening nothing either way.
 */
export async function waitForMeshStream<A>(options: {
  readonly current: () => MeshChannel | undefined;
  readonly fresh: () => Promise<MeshChannel>;
  readonly open: (channel: MeshChannel) => A;
  readonly signal?: AbortSignal;
}): Promise<A> {
  while (true) {
    options.signal?.throwIfAborted();
    const held = options.current();
    const channel =
      held === undefined || held.closed || held.retired ? await options.fresh() : held;
    options.signal?.throwIfAborted();
    // The loop cannot spin: it waits only on an open channel that has not retired, where
    // `whenStreamFreed` settles only on a stream going, a wake, a retirement or an abort. A fresh
    // channel that closed or retired would settle at once, every time, so it ends the wait here.
    if (channel.closed || channel.retired) {
      throw new MeshProtocolError({
        reason: "channel_closed",
        detail: "The fresh channel takes no new streams.",
      });
    }
    if (!channel.full) return options.open(channel);
    await channel.whenStreamFreed(options.signal);
  }
}
