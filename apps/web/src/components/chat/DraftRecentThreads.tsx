import {
  buildProjectGroups,
  selectProjectGroupingSettings,
} from "@t3tools/client-runtime/state/project-grouping";
import type { RecentProjectThread } from "@t3tools/client-runtime/state/recent-threads";
import { scopeThreadRef } from "@t3tools/client-runtime/environment";
import type { ScopedProjectRef } from "@t3tools/contracts/environment";
import { useNavigate } from "@tanstack/react-router";
import { T } from "gt-react";
import { useId } from "react";

import { useClientSettings } from "~/hooks/useSettings";
import { useProjects } from "~/state/entities";
import { useRecentProjectThreads } from "~/state/recentProjectThreads";
import { textDirection } from "~/textDirection";
import { buildThreadRouteParams } from "~/threadRoutes";

import { RelativeTimeLabel } from "../sidebar/SidebarThreadRow";
import { useThreadIntentPrefetch } from "../sidebar/useThreadIntentPrefetch";

/** The project's last threads under an empty draft, to pick one up again or see where it was left. */
export function DraftRecentThreads(props: { readonly projectRef: ScopedProjectRef }) {
  const headingId = useId();
  const { environmentId, projectId } = props.projectRef;
  const projects = useProjects();
  const settings = useClientSettings(selectProjectGroupingSettings);
  const group = buildProjectGroups({ projects, settings }).find((candidate) =>
    candidate.memberProjectRefs.some(
      (ref) => ref.environmentId === environmentId && ref.projectId === projectId,
    ),
  );
  const threads = useRecentProjectThreads(group?.memberProjectRefs ?? [props.projectRef]);
  if (threads.length === 0) return null;
  return (
    <section aria-labelledby={headingId}>
      <h2 id={headingId} className="px-3 pb-1 text-muted-foreground text-xs">
        <T>Recent threads</T>
      </h2>
      <ul>
        {threads.map((thread) => (
          <li key={`${thread.environmentId}:${thread.id}`}>
            <RecentThreadRow thread={thread} />
          </li>
        ))}
      </ul>
    </section>
  );
}

function RecentThreadRow({ thread }: { readonly thread: RecentProjectThread }) {
  const navigate = useNavigate();
  const threadRef = scopeThreadRef(thread.environmentId, thread.id);
  const prefetch = useThreadIntentPrefetch(threadRef);
  return (
    <button
      type="button"
      {...prefetch}
      onClick={() =>
        void navigate({
          to: "/$environmentId/$threadId",
          params: buildThreadRouteParams(threadRef),
        })
      }
      className="flex w-full cursor-pointer items-center gap-3 rounded-lg px-3 py-1.5 text-start text-sm outline-hidden hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring focus-visible:ring-inset pointer-coarse:py-2.5"
    >
      <span className="min-w-0 flex-1 truncate" dir={textDirection(thread.title)}>
        {thread.title}
      </span>
      <span className="shrink-0 text-muted-foreground text-xs tabular-nums">
        <RelativeTimeLabel timestamp={thread.usedAt} />
      </span>
    </button>
  );
}
