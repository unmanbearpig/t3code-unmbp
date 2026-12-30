import { useAtomValue } from "@effect/atom-react";
import {
  createRecentProjectThreadsAtom,
  RECENT_PROJECT_THREAD_COUNT,
} from "@t3tools/client-runtime/state/recent-threads";
import { resolveOlderSettledScopes } from "@t3tools/client-runtime/state/thread-list";
import type { ScopedProjectRef } from "@t3tools/contracts/environment";

import { useOlderSettledShelf, useOlderSettledShelfGrowth } from "./olderSettledShelf.ts";
import { environmentThreadShells } from "./threads.ts";

const recentProjectThreadsAtom = createRecentProjectThreadsAtom(
  environmentThreadShells.visibleThreadShellsAtom,
);

/**
 * The last threads of a project group. Shells leave older settled threads out, so a project left
 * alone for a while has none here until a page of them is read.
 */
export function useRecentProjectThreads(projectRefs: ReadonlyArray<ScopedProjectRef>) {
  const threads = useAtomValue(recentProjectThreadsAtom(projectRefs));
  const shelf = useOlderSettledShelf({
    scopes: resolveOlderSettledScopes({
      environmentIds: [...new Set(projectRefs.map((ref) => ref.environmentId))],
      projectRefs,
    }),
    expanded: true,
    visibleCount: RECENT_PROJECT_THREAD_COUNT,
  });
  useOlderSettledShelfGrowth(shelf, threads);
  return threads;
}
