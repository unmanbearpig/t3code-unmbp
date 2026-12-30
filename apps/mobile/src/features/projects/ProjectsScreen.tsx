import { buildHomeProjectScopes } from "@t3tools/client-runtime/state/home-project-scopes";
import { StackActions, useNavigation } from "@react-navigation/native";
import { useGT, useMessages } from "gt-react-native";
import { useRef, useState } from "react";
import { type TextInputInstance, View } from "react-native";

import { ScreenHeaderButton } from "../../components/ui/ScreenHeaderButton";
import { SearchField } from "../../components/ui/SearchField";
import { uuidv4 } from "../../lib/uuid";
import { useProjects } from "../../state/entities";
import { useMobileProjectGroupingSettings } from "../../state/project-grouping";
import { useWorkspaceState } from "../../state/workspace";
import { useProjectsInSidebarOrder } from "../home/projects-in-sidebar-order";
import { useSelectWorkspaceDetail } from "../layout/workspace/useSelectWorkspaceDetail";
import { SettingsScreen } from "../settings/components/SettingsScreen";
import { ProjectPickerList } from "../threads/ProjectPickerList";

/** The Projects tab: every project, last used first; picking one opens a new thread in it. */
export function ProjectsScreen() {
  const gt = useGT();
  const m = useMessages();
  const projects = useProjectsInSidebarOrder(useProjects());
  const { sidebarProjectGroupingMode } = useMobileProjectGroupingSettings();
  const projectScopes = buildHomeProjectScopes(
    { projects, environmentId: null, projectGroupingMode: sidebarProjectGroupingMode },
    m,
  );
  const [searchText, setSearchText] = useState("");
  const searchInputRef = useRef<TextInputInstance>(null);
  const selectDetail = useSelectWorkspaceDetail();
  const navigation = useNavigation();
  const { hasReadyEnvironment } = useWorkspaceState().state;
  return (
    <SettingsScreen title={gt`Projects`} workspaceRoot>
      <ProjectPickerList
        projectScopes={projectScopes}
        preferredEnvironmentId={null}
        searchText={searchText}
        header={
          <View className="flex-row items-center gap-1">
            <SearchField
              inputRef={searchInputRef}
              autoFocus={false}
              accessibilityLabel={gt`Search projects`}
              clearAccessibilityLabel={gt`Clear search`}
              placeholder={gt`Search projects`}
              value={searchText}
              onChangeText={setSearchText}
            />
            {hasReadyEnvironment ? (
              <ScreenHeaderButton
                accessibilityLabel={gt`Add project`}
                icon="plus"
                onPress={() => navigation.dispatch(StackActions.push("AddProject"))}
              />
            ) : null}
          </View>
        }
        onSelectProject={(project) => {
          setSearchText("");
          selectDetail({
            name: "Thread",
            params: {
              draft: {
                requestId: uuidv4(),
                environmentId: String(project.environmentId),
                projectId: String(project.id),
              },
            },
          });
        }}
      />
    </SettingsScreen>
  );
}
