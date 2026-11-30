import { generateMeshIdentityKeyPair } from "@t3tools/shared/mesh/keys.testkit";
import { NodeHttpServer } from "@effect/platform-node";
import { EventId, type OrchestrationV2StoredEvent, ThreadId } from "@t3tools/contracts";
import { expect, it } from "@effect/vitest";
import type * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { idleThreadProjection, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as LinkThreadHttp from "../peer/linkThreadHttp.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as PeerThreadRelay from "../peer/PeerThreadRelay.ts";
import {
  certified,
  entryFor,
  linking,
  serveMachine,
  trust,
  withIdentity,
} from "./MeshChannel.testkit.ts";
import { MeshChannelLimits } from "./MeshChannelRoute.ts";

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box", { linkThreadStream: true });
const boxThread = ThreadId.make("thread:box");
const boxShell = { ...liveThreadShell(boxThread, { activeRunId: null }), title: "On the box" };
const boxProjection = idleThreadProjection(boxShell);

const archived = (sequence: number): OrchestrationV2StoredEvent => ({
  sequence,
  commandId: null,
  event: {
    id: EventId.make(`event:${sequence}`),
    type: "thread.archived",
    threadId: boxThread,
    occurredAt: DateTime.makeUnsafe(0),
    payload: boxProjection.thread,
  },
});

// Past every bound a channel has: the anonymous lifetime and its grace, and an hour.
const CROSSING = Duration.minutes(66);
const STEP = Duration.seconds(20);

it.effect(
  "a linked thread followed over a mesh link runs past every channel deadline unbroken",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        expect(Duration.toMillis(CROSSING)).toBeGreaterThan(
          Duration.toMillis(
            Duration.sum(
              MeshChannelLimits.defaultValue().anonymous.lifetime,
              MeshChannelLimits.defaultValue().anonymous.drainGrace,
            ),
          ),
        );
        const live = yield* Queue.unbounded<OrchestrationV2StoredEvent, Cause.Done>();
        const threads = Layer.mock(ThreadManagement.ThreadManagementService)({
          getThreadShell: (threadId) => Effect.succeed(threadId === boxThread ? boxShell : null),
          ensureLegacyTranscript: () => Effect.void,
          getThreadSnapshotWindow: () =>
            Effect.succeed({ snapshotSequence: 7, projection: boxProjection } as never),
          streamStoredEventsFrom: () => Stream.fromQueue(live),
        });
        const identity = generateMeshIdentityKeyPair();
        const b = yield* serveMachine({
          descriptor: withIdentity(box, identity),
          proof: identity,
          channel: certified(identity, box.environmentId),
          routes: LinkThreadHttp.layer,
        }).pipe(
          Effect.provide(
            Layer.merge(threads, Layer.mock(OrchestrationEventStore.OrchestrationEventStore)({})),
          ),
        );
        const a = yield* linking(laptop);
        yield* trust(a, yield* entryFor(box, identity, b.url), b);
        const relay = yield* PeerThreadRelay.layer.pipe(
          Layer.provide(Layer.succeedContext(a.context)),
          Layer.build,
          Effect.map((context) => Context.get(context, PeerThreadRelay.PeerThreadRelay)),
        );
        const received = yield* Queue.unbounded<unknown>();
        const failure = yield* Queue.unbounded<unknown>();
        yield* relay.subscribe({ environmentId: box.environmentId, threadId: boxThread }).pipe(
          Stream.runForEach((item) => Queue.offer(received, item)),
          Effect.catchCause((cause) => Queue.offer(failure, cause)),
          Effect.forkScoped,
        );
        // The next item, or the failure that ended the subscription, whichever comes first.
        const next = Queue.take(received).pipe(
          Effect.raceFirst(Queue.take(failure).pipe(Effect.flatMap((cause) => Effect.die(cause)))),
        );
        expect(yield* next).toMatchObject({ kind: "snapshot" });
        const steps = Math.ceil(Duration.toMillis(CROSSING) / Duration.toMillis(STEP));
        for (let index = 0; index < steps; index += 1) {
          yield* TestClock.adjust(STEP);
          // Each step's event arriving is what keeps the clock from running ahead of the bytes.
          yield* Queue.offer(live, archived(8 + index));
          expect(yield* next).toMatchObject({ kind: "event", sequence: 8 + index });
        }
        expect(yield* Queue.size(failure)).toBe(0);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
