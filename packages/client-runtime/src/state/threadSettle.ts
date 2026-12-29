import type { OrchestrationV2PendingBackgroundTask } from "@t3tools/contracts/orchestrationV2";
import {
  backgroundWorkHoldsCompletion,
  isPullRequestWatchTask,
} from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { type M, mSource, msg, part, plural } from "gt-i18n";

import type { EnvironmentThreadShell } from "./models.ts";
import { presentPendingBackgroundWork } from "./threadExecution.ts";

type SettlingThread = Pick<
  EnvironmentThreadShell,
  "title" | "pendingBackgroundTasks" | "settledOverride"
>;

const LISTED_WORK_LIMIT = 6;
const WORK_LABEL_LIMIT = 100;

// The server refuses a settle over work the agent waits on, so that is not listed.
const endsOnSettle = (task: OrchestrationV2PendingBackgroundTask) =>
  !isPullRequestWatchTask(task) && !backgroundWorkHoldsCompletion([task]);

/** What to ask before settling the threads, or null when no running work ends with it. */
export function settleQuestion(
  threads: ReadonlyArray<SettlingThread>,
  resolve: M = mSource,
): { readonly title: string; readonly message: string } | null {
  const ending = threads.flatMap((thread) => {
    if (thread.settledOverride === "settled") return [];
    const work = presentPendingBackgroundWork(
      thread.pendingBackgroundTasks.filter(endsOnSettle),
      resolve,
    );
    return (work?.items ?? []).map(({ label }) => {
      const line = label.replaceAll(/\s+/gu, " ");
      const shown =
        line.length > WORK_LABEL_LIMIT ? `${line.slice(0, WORK_LABEL_LIMIT - 1)}…` : line;
      return threads.length === 1 ? shown : `${thread.title}: ${shown}`;
    });
  });
  if (ending.length === 0) return null;
  const unlisted = ending.length - LISTED_WORK_LIMIT;
  return {
    title: resolve(msg("Settle and end what is still running?")),
    message: [
      threads.length === 1
        ? resolve(msg("Settling this thread ends:"))
        : resolve(msg("Settling these threads ends:")),
      ...ending.slice(0, LISTED_WORK_LIMIT).map((label) => `• ${label}`),
      ...(unlisted > 0
        ? [
            resolve(
              msg`${plural(
                { count: unlisted },
                {
                  one: part`• ${{ count: unlisted }} more`,
                  other: part`• ${{ count: unlisted }} more`,
                },
              )}`,
            ),
          ]
        : []),
    ].join("\n"),
  };
}
