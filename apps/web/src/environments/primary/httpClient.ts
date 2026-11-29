import { makeEnvironmentHttpApiClient } from "@t3tools/client-runtime/rpc";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { resolvePrimaryEnvironmentHttpUrl, waitForPrimaryEnvironmentTarget } from "./target";

type PrimaryEnvironmentHttpApiClient = Effect.Success<
  ReturnType<typeof makeEnvironmentHttpApiClient>
>;

export interface PrimaryEnvironmentHttpClient {
  readonly PrimaryEnvironmentHttpClient: unique symbol;
}

export const PrimaryEnvironmentHttpClient: Context.Service<
  PrimaryEnvironmentHttpClient,
  PrimaryEnvironmentHttpApiClient
> = Context.Service("@t3tools/web/environments/primary/httpClient/PrimaryEnvironmentHttpClient");

/**
 * The primary client layer, with `makeClient` building the client for the primary's base URL.
 * The build waits while a desktop app has not published that URL yet.
 */
export const layerWith = <E, R>(
  makeClient: (baseUrl: string) => Effect.Effect<PrimaryEnvironmentHttpApiClient, E, R>,
) =>
  Layer.effect(
    PrimaryEnvironmentHttpClient,
    Effect.promise(() => waitForPrimaryEnvironmentTarget()).pipe(
      Effect.andThen(Effect.suspend(() => makeClient(resolvePrimaryEnvironmentHttpUrl("/")))),
    ),
  );

export const layer = layerWith(makeEnvironmentHttpApiClient);
