import type { EnvironmentId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ScopedProjectRef } from "@t3tools/contracts/environment";
import { threadRecentUse } from "@t3tools/shared/paletteSearch";
import * as DateTime from "effect/DateTime";
import * as Atom from "effect/reactivity/Atom";

import { parseProjectRefCollectionKey, projectKey, projectRefCollectionKey } from "./entities.ts";
import type { EnvironmentThreadShell } from "./models.ts";
import { sameData } from "./sameData.ts";
import { filterSearchableThreads, threadSearchRecency } from "./threadSearch.ts";

export const RECENT_PROJECT_THREAD_COUNT = 5;

export interface RecentProjectThread {
  readonly environmentId: EnvironmentId;
  readonly id: ThreadId;
  readonly title: string;
  /** When the user last wrote in the thread or opened it, which is what the list sorts by. */
  readonly usedAt: string;
}

/** The threads the user last used in a project group, ranked like the palette's Recent Threads. */
export function recentProjectThreads(
  threads: ReadonlyArray<EnvironmentThreadShell>,
  projectRefs: ReadonlyArray<ScopedProjectRef>,
): ReadonlyArray<RecentProjectThread> {
  const projectKeys = new Set(projectRefs.map(projectKey));
  return filterSearchableThreads(threads.filter((thread) => projectKeys.has(projectKey(thread))))
    .map((thread) => ({ thread, usedAt: threadRecentUse(threadSearchRecency(thread)) }))
    .sort(
      (left, right) => right.usedAt - left.usedAt || (left.thread.id < right.thread.id ? 1 : -1),
    )
    .slice(0, RECENT_PROJECT_THREAD_COUNT)
    .map(({ thread, usedAt }) => ({
      environmentId: thread.environmentId,
      id: thread.id,
      title: thread.title,
      usedAt: DateTime.formatIso(DateTime.makeUnsafe(usedAt)),
    }));
}

/** Shells change on every agent tick, so readers only see a new list when a row's text would. */
export function createRecentProjectThreadsAtom(
  threadShellsAtom: Atom.Atom<ReadonlyArray<EnvironmentThreadShell>>,
) {
  const family = Atom.family((key: string) => {
    const projectRefs = parseProjectRefCollectionKey(key);
    return Atom.make((get) => recentProjectThreads(get(threadShellsAtom), projectRefs)).pipe(
      Atom.withEquality<ReadonlyArray<RecentProjectThread>>(sameData),
      Atom.withLabel(`recent-project-threads:${key}`),
    );
  });
  return (projectRefs: ReadonlyArray<ScopedProjectRef>) =>
    family(projectRefCollectionKey(projectRefs));
}
