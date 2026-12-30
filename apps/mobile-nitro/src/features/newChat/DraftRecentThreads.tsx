import type { ScopedProjectRef } from "@t3tools/contracts/environment";
import { msg } from "gt-i18n";
import { type StackNavigationProp, useNavigation } from "nitro-ui-navigation";
import { Text, View } from "nitro-ui-renderer";

import { useMessages } from "../../i18n/messages.ts";
import type { DetailRoutes } from "../../routes.ts";
import { useRecentProjectThreads } from "../../state/recentProjectThreads.ts";
import { Pressable } from "../../ui/Pressable.tsx";
import { RelativeTimeText } from "../../ui/RelativeTimeText.tsx";
import { useTheme } from "../../ui/theme.ts";
import { dismissKeyboard } from "../../ui/uikit.ts";

/** apps/mobile's DraftRecentThreads: the project's last threads under an empty draft. */
export function DraftRecentThreads(props: {
  readonly projectRefs: ReadonlyArray<ScopedProjectRef>;
  readonly projectLabel: string;
}) {
  const theme = useTheme();
  const m = useMessages();
  const navigation = useNavigation<StackNavigationProp<DetailRoutes>>();
  const threads = useRecentProjectThreads(props.projectRefs);
  if (threads.length === 0) return null;
  return (
    <View layout={{ alignSelf: "stretch", alignItems: "center" }}>
      <View layout={{ width: "100%", maxWidth: 420 }}>
        <Text
          fontSize={14}
          color={theme.muted}
          layout={{ paddingLeft: 12, paddingRight: 12, paddingBottom: 4 }}
        >
          {m(msg("Recent threads"))}
        </Text>
        {threads.map((thread) => (
          <Pressable
            key={`${thread.environmentId}:${thread.id}`}
            onPress={() => {
              dismissKeyboard();
              navigation.replace("Thread", {
                environmentId: thread.environmentId,
                threadId: thread.id,
                title: thread.title,
                subtitle: props.projectLabel,
              });
            }}
            layout={{
              flexDirection: "row",
              alignItems: "center",
              gap: 12,
              height: 44,
              paddingLeft: 12,
              paddingRight: 12,
            }}
          >
            <Text
              fontSize={16}
              color={theme.foreground}
              numberOfLines={1}
              iosRenderer="label"
              ellipsizeMode="tail"
              layout={{ flex: 1 }}
            >
              {thread.title}
            </Text>
            <RelativeTimeText timestamp={thread.usedAt} fontSize={14} color={theme.muted} />
          </Pressable>
        ))}
      </View>
    </View>
  );
}
