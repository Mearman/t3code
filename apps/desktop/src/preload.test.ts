import type { DesktopBridge } from "@t3tools/contracts";
import { afterEach, assert, describe, it, vi } from "vite-plus/test";

import * as IpcChannels from "./ipc/channels.ts";

const { exposed, invoke, sendSync } = vi.hoisted(() => ({
  exposed: new Map<string, unknown>(),
  invoke: vi.fn((_channel: string, _payload?: unknown) => Promise.resolve(undefined)),
  sendSync: vi.fn((_channel: string): unknown => undefined),
}));
vi.mock("electron", () => ({
  contextBridge: { exposeInMainWorld: (name: string, api: unknown) => exposed.set(name, api) },
  ipcRenderer: { invoke, sendSync, on: vi.fn(), removeListener: vi.fn() },
  webFrame: { getZoomFactor: () => 1 },
  webUtils: { getPathForFile: () => "" },
}));
vi.mock("@clerk/electron/preload", () => ({ exposeClerkBridge: vi.fn() }));

const isDesktopBridge = (value: unknown): value is DesktopBridge =>
  typeof value === "object" && value !== null && "setPrimaryUnavailableShown" in value;

describe("desktop preload", () => {
  afterEach(() => {
    vi.unstubAllGlobals();
    vi.resetModules();
  });

  it("names the page main started for this document in every report", async () => {
    vi.stubGlobal("window", Object.assign(new EventTarget(), { localStorage: undefined }));
    vi.stubGlobal(
      "document",
      Object.assign(new EventTarget(), {
        fullscreenElement: null,
        documentElement: { style: { setProperty: vi.fn() } },
      }),
    );
    sendSync.mockImplementation((channel) =>
      channel === IpcChannels.START_MAIN_PAGE_CHANNEL ? 7 : undefined,
    );

    await import("./preload.ts");
    const bridge = exposed.get("desktopBridge");
    if (!isDesktopBridge(bridge)) throw new Error("the preload exposed no desktop bridge");
    await bridge.setPrimaryUnavailableShown(true);

    assert.deepEqual(
      sendSync.mock.calls.filter(([channel]) => channel === IpcChannels.START_MAIN_PAGE_CHANNEL),
      [[IpcChannels.START_MAIN_PAGE_CHANNEL]],
    );
    assert.deepEqual(invoke.mock.calls.at(-1), [
      IpcChannels.SET_PRIMARY_UNAVAILABLE_SHOWN_CHANNEL,
      { load: 7, shown: true },
    ]);
  });
});
