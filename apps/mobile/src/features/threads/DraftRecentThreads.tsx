import type { EnvironmentProject } from "@t3tools/client-runtime/state/shell";
import { T } from "gt-react-native";
import { Pressable, View } from "react-native";

import { RelativeTime } from "../../components/RelativeTime";
import { AppText as Text } from "../../components/ui/AppText";
import { useRecentProjectThreads } from "../../state/recent-project-threads";
import type { HomeProjectScope } from "../home/homeThreadList";
import { useSelectWorkspaceDetail } from "../layout/workspace/useSelectWorkspaceDetail";

/** The project's last threads under an empty draft, to pick one up again or see where it was left. */
export function DraftRecentThreads(props: {
  readonly project: EnvironmentProject;
  readonly projectScopes: ReadonlyArray<HomeProjectScope>;
  readonly disabled: boolean;
}) {
  const { environmentId, id: projectId } = props.project;
  const scope = props.projectScopes.find((candidate) =>
    candidate.projectRefs.some(
      (ref) => ref.environmentId === environmentId && ref.projectId === projectId,
    ),
  );
  const threads = useRecentProjectThreads(scope?.projectRefs ?? [{ environmentId, projectId }]);
  const selectDetail = useSelectWorkspaceDetail();
  if (threads.length === 0) return null;
  return (
    <View className="w-full max-w-[480px] px-4 pt-6" testID="new-task-recent-threads">
      <Text className="px-3 pb-1 text-sm text-foreground-muted" accessibilityRole="header">
        <T>Recent threads</T>
      </Text>
      {threads.map((thread) => (
        <Pressable
          key={`${thread.environmentId}:${thread.id}`}
          accessibilityRole="button"
          accessibilityLabel={thread.title}
          disabled={props.disabled}
          onPress={() =>
            selectDetail({
              name: "Thread",
              params: {
                environmentId: String(thread.environmentId),
                threadId: String(thread.id),
              },
            })
          }
          className="min-h-11 flex-row items-center gap-3 rounded-xl px-3 active:bg-subtle"
        >
          <Text className="min-w-0 flex-1 text-base text-foreground" numberOfLines={1}>
            {thread.title}
          </Text>
          <Text className="text-sm text-foreground-muted">
            <RelativeTime timestamp={thread.usedAt} />
          </Text>
        </Pressable>
      ))}
    </View>
  );
}
