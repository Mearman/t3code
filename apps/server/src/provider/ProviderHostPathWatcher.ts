import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import { awaitLoginShellPath, LoginShellPathUnread } from "../os-jank.ts";
import * as DesktopTelemetryReceiver from "../resourceTelemetry/DesktopTelemetryReceiver.ts";
import * as ProviderRegistry from "./ProviderRegistry.ts";

/**
 * A shell PATH can arrive after drivers were built and checked against a bare one: from the desktop,
 * or from a login shell that did not answer while the server started.
 */
export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const receiver = yield* DesktopTelemetryReceiver.DesktopTelemetryReceiver;
    const providers = yield* ProviderRegistry.ProviderRegistry;
    yield* receiver.pathChanges.pipe(
      Stream.runForEach(() => providers.rebuildMissingAndRefresh),
      Effect.forkScoped,
    );
    if (yield* LoginShellPathUnread) {
      yield* awaitLoginShellPath().pipe(
        Effect.andThen(providers.rebuildMissingAndRefresh),
        Effect.forkScoped,
      );
    }
  }),
);
