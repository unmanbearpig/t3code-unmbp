import { useAtomValue } from "@effect/atom-react";
import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import {
  buildHomeProjectScopes,
  type HomeProjectScope,
  sortHomeProjectScopes,
} from "@t3tools/client-runtime/state/home-project-scopes";
import {
  isPickableProjectMember,
  isRepositoryRootProject,
  pickableProjectGroups,
} from "@t3tools/client-runtime/state/project-grouping";
import { isScratchProject } from "@t3tools/client-runtime/state/projects";
import {
  isAtomCommandInterrupted,
  runAtomCommand,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentProject } from "@t3tools/client-runtime/state/shell";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { foldLatinDiacritics } from "@t3tools/shared/path";
import { msg, part, plural } from "gt-i18n";
import { type ComponentProps, useEffect, useMemo, useRef, useState } from "react";
import { type StackNavigationProp, useNavigation } from "nitro-ui-navigation";
import { Text, View } from "nitro-ui-renderer";

import { m as mNow, useMessages } from "../../i18n/messages.ts";
import { openNewChatWithDraft, openTabDetail } from "../../navigation/rootNavigation.ts";
import type { DetailRoutes } from "../../routes.ts";
import {
  beginNewChat,
  type NewChatDraft,
  newChatDraftAtom,
  updateNewChat,
} from "../../state/newChat.ts";
import { readNewThreadProject } from "../../state/newThreadProject.ts";
import { preferencesAtom } from "../../state/preferences.ts";
import { projectEnvironment } from "../../state/projects.ts";
import { appAtomRegistry } from "../../state/registry.ts";
import { environmentServerConfigsAtom } from "../../state/threadList.ts";
import { environmentProjects, environmentThreadShells } from "../../state/threads.ts";
import { Button } from "../../ui/Button.tsx";
import { GroupedSection } from "../../ui/Grouped.tsx";
import { Icon } from "../../ui/Icon.tsx";
import { NavigationBar, useSearchField } from "../../ui/NavigationBar.tsx";
import { middleEllipsis } from "../../ui/middleEllipsis.ts";
import { Pressable } from "../../ui/Pressable.tsx";
import { ProjectFavicon } from "../../ui/ProjectFavicon.tsx";
import { ScrollPage } from "../../ui/ScrollPage.tsx";
import { useTheme } from "../../ui/theme.ts";
import { alert, dismissKeyboard } from "../../ui/uikit.ts";
import { newChatTargetsAtom, useNewChatContext } from "./newChatContext.ts";

/**
 * apps/mobile's getProjectScopeSelectionTarget: the group's open copy on a connected environment,
 * the draft's environment first, a repository root ahead of a sub-folder.
 */
function selectionTarget(
  scope: HomeProjectScope,
  preferredEnvironmentId: EnvironmentId | null,
  connected: ReadonlySet<EnvironmentId>,
): EnvironmentProject {
  const rank = (project: EnvironmentProject) =>
    project.environmentId === preferredEnvironmentId ? 0 : project === scope.representative ? 1 : 2;
  const open = scope.projects
    .filter(isPickableProjectMember)
    .toSorted(
      (left, right) =>
        rank(left) - rank(right) ||
        Number(isRepositoryRootProject(right)) - Number(isRepositoryRootProject(left)),
    );
  return (
    open.find((project) => connected.has(project.environmentId)) ?? open[0] ?? scope.representative
  );
}

// About what a 12 pt line holds in a phone-width row; wider rows rarely need it.
const SUBTITLE_MAX_CHARS = 40;

function PickerRow(props: {
  readonly leading: React.ReactNode;
  readonly title: string;
  readonly subtitle: string;
  readonly disabled?: boolean;
  readonly onPress: () => void;
}) {
  const theme = useTheme();
  const row = (
    <View
      layout={{
        flexDirection: "row",
        alignItems: "center",
        gap: 13,
        paddingLeft: 16,
        paddingRight: 16,
        paddingTop: 14,
        paddingBottom: 14,
      }}
      style={{ opacity: props.disabled === true ? 0.45 : 1 }}
    >
      <View layout={{ width: 20, height: 28, alignItems: "center", justifyContent: "center" }}>
        {props.leading}
      </View>
      <View layout={{ flex: 1, gap: 1 }}>
        <Text
          fontSize={16}
          fontWeight="bold"
          color={theme.foreground}
          numberOfLines={1}
          iosRenderer="label"
        >
          {props.title}
        </Text>
        <Text
          fontSize={12}
          color={theme.muted}
          numberOfLines={1}
          iosRenderer="label"
          ellipsizeMode="tail"
        >
          {middleEllipsis(props.subtitle, SUBTITLE_MAX_CHARS)}
        </Text>
      </View>
      <Icon name="chevron.right" size={12} color={theme.chevron} />
    </View>
  );
  return props.disabled === true ? row : <Pressable onPress={props.onPress}>{row}</Pressable>;
}

/** The searchable project groups, last used first, with "No project" above them. */
function ProjectList(props: {
  /** Where "No project" starts and which copy of a project wins; null takes any connected machine. */
  readonly environmentId: EnvironmentId | null;
  readonly query: string;
  readonly onPick: (target: Partial<Omit<NewChatDraft, "threadId">>) => void;
  readonly onAddProject: () => void;
}) {
  const { environmentId, query, onPick } = props;
  const theme = useTheme();
  const m = useMessages();
  const navigation = useNavigation();
  const allProjects = useAtomValue(environmentProjects.projectsAtom);
  const targets = useAtomValue(newChatTargetsAtom);
  const threads = useAtomValue(environmentThreadShells.navigationThreadShellsAtom);
  const serverConfigs = useAtomValue(environmentServerConfigsAtom);
  const projectGroupingMode = useAtomValue(preferencesAtom, (p) => p.projectGroupingMode);
  const scratchTargets = targets.filter(
    (target) =>
      (environmentId === null || target.environmentId === environmentId) &&
      (serverConfigs.get(target.environmentId)?.scratchWorkspaceRoot ?? null) !== null,
  );
  const scratchTarget = scratchTargets.find((target) => target.connected) ?? scratchTargets[0];
  const scratchReady = scratchTarget?.connected === true;
  // A scratch folder still being created must not land after another choice or after leaving.
  const pendingScratchRef = useRef<AbortController | null>(null);
  useEffect(() => {
    const cancel = () => {
      pendingScratchRef.current?.abort();
      pendingScratchRef.current = null;
    };
    const offBlur = navigation.addListener("blur", cancel);
    return () => {
      offBlur();
      cancel();
    };
  }, [navigation]);

  const scopes = useMemo(
    () =>
      pickableProjectGroups(
        sortHomeProjectScopes({
          scopes: buildHomeProjectScopes(
            { projects: allProjects, environmentId: null, projectGroupingMode },
            m,
          ),
          threads,
          pendingTasks: [],
          projectSortOrder: "updated_at",
        }),
      ),
    [allProjects, projectGroupingMode, threads, m],
  );
  // The scratch folder has its own row above the list.
  const listed = scopes.filter(
    (scope) =>
      !scope.projects.every((project) =>
        isScratchProject(project, serverConfigs.get(project.environmentId)?.scratchWorkspaceRoot),
      ),
  );
  const fold = (text: string) =>
    foldLatinDiacritics(text)
      .toLowerCase()
      .replace(/[\u2018\u2019]/g, "'");
  const needle = fold(query.trim());
  const visible =
    needle === ""
      ? listed
      : listed.filter(
          (scope) =>
            fold(scope.title).includes(needle) ||
            scope.projects.some(
              (project) =>
                fold(project.title).includes(needle) ||
                fold(project.workspaceRoot).includes(needle),
            ),
        );
  const connected = new Set(
    targets.flatMap((target) => (target.connected ? [target.environmentId] : [])),
  );

  const addProject = () => {
    dismissKeyboard();
    props.onAddProject();
  };
  const choose = (picked: EnvironmentProject) => {
    const project = readNewThreadProject(picked);
    pendingScratchRef.current?.abort();
    pendingScratchRef.current = null;
    dismissKeyboard();
    onPick({
      environmentId: project.environmentId,
      projectId: project.id,
      baseBranch: null,
      repositories: null,
    });
  };
  const startScratch = async () => {
    if (
      scratchTarget === undefined ||
      !scratchReady ||
      !navigation.isFocused() ||
      pendingScratchRef.current !== null
    ) {
      return;
    }
    const draft = appAtomRegistry.get(newChatDraftAtom);
    const request = new AbortController();
    pendingScratchRef.current = request;
    const result = await runAtomCommand(
      appAtomRegistry,
      projectEnvironment.openScratch,
      { environmentId: scratchTarget.environmentId, input: {} },
      { reportFailure: false, signal: request.signal },
    );
    if (request.signal.aborted || pendingScratchRef.current !== request) return;
    pendingScratchRef.current = null;
    if (!navigation.isFocused() || appAtomRegistry.get(newChatDraftAtom) !== draft) return;
    if (result._tag === "Failure") {
      if (!isAtomCommandInterrupted(result)) {
        alert(
          mNow(msg("Could not start without a project")),
          errorDisplayMessage(squashAtomCommandFailure(result), mNow) ??
            mNow(msg("The folder for threads without a project could not be created.")),
        );
      }
      return;
    }
    onPick({
      environmentId: result.value.environmentId,
      projectId: result.value.id,
      workspaceMode: "local",
      baseBranch: null,
      repositories: null,
    });
  };

  return (
    <ScrollPage gap={12} paddingTop={8} paddingBottom={36} paddingHorizontal={20}>
      {scratchTarget !== undefined && listed.length > 0 ? (
        <GroupedSection key="scratch">
          <PickerRow
            leading={<Icon name="text.bubble" size={18} color={theme.iconMuted} />}
            title={m(msg("No project"))}
            subtitle={m(msg("Start a task without a project"))}
            disabled={!scratchReady}
            onPress={() => void startScratch()}
          />
        </GroupedSection>
      ) : null}
      {listed.length === 0 ? (
        <View
          key="empty"
          layout={{
            alignItems: "center",
            gap: 12,
            padding: 24,
            paddingTop: 32,
            paddingBottom: 32,
          }}
          style={{ background: theme.groupedCard, cornerRadius: 24 }}
        >
          <Text fontSize={18} fontWeight="bold" color={theme.foreground}>
            {m(msg("No projects yet"))}
          </Text>
          {connected.size === 0 ? null : (
            <Button label={m(msg("Add new project"))} tone="primary" onPress={addProject} />
          )}
          {scratchReady ? (
            <Button
              label={m(msg("Start without a project"))}
              tone="secondary"
              onPress={() => void startScratch()}
            />
          ) : null}
        </View>
      ) : visible.length === 0 ? (
        <View key="none" layout={{ alignItems: "center", gap: 8, padding: 24, paddingTop: 32 }}>
          <Text fontSize={18} fontWeight="bold" color={theme.foreground}>
            {m(msg("No matching projects"))}
          </Text>
          <Text fontSize={14} color={theme.muted} numberOfLines={0}>
            {m(msg("Try a different project name or workspace path."))}
          </Text>
        </View>
      ) : (
        <GroupedSection key="projects">
          {visible.map((scope) => {
            const project = selectionTarget(scope, environmentId, connected);
            return (
              <PickerRow
                key={scope.key}
                leading={
                  <ProjectFavicon
                    environmentId={scope.representative.environmentId}
                    projectTitle={scope.representative.title}
                    workspaceRoot={scope.representative.workspaceRoot}
                    faviconPath={scope.representative.faviconPath}
                    projectIcon={scope.representative.projectIcon}
                    size={20}
                  />
                }
                title={scope.title}
                subtitle={
                  scope.projects.length > 1
                    ? m(
                        msg`${plural(
                          { count: scope.projects.length },
                          { other: part`${{ count: scope.projects.length }} workspaces` },
                        )}`,
                      )
                    : project.workspaceRoot
                }
                onPress={() => choose(project)}
              />
            );
          })}
        </GroupedSection>
      )}
    </ScrollPage>
  );
}

function ProjectListScreen(props: {
  readonly title: string;
  readonly environmentId: EnvironmentId | null;
  readonly tabRoot?: boolean;
  readonly onPick: ComponentProps<typeof ProjectList>["onPick"];
  readonly onAddProject: () => void;
}) {
  const theme = useTheme();
  const m = useMessages();
  const connected = useAtomValue(newChatTargetsAtom, (targets) =>
    targets.some((target) => target.connected),
  );
  const [query, setQuery] = useState("");
  const searchField = useSearchField();
  return (
    <View layout={{ flex: 1 }} style={{ background: theme.screen }}>
      <NavigationBar
        title={{ text: props.title }}
        railCompose={props.tabRoot === true}
        search={{
          placeholder: m(msg("Search projects")),
          onChange: setQuery,
          field: searchField,
        }}
        {...(connected
          ? {
              actions: {
                items: [{ id: "add", title: m(msg("Add project")), systemImage: "plus" }],
                onSelect: () => {
                  dismissKeyboard();
                  props.onAddProject();
                },
              },
            }
          : {})}
      />
      <ProjectList
        environmentId={props.environmentId}
        query={query}
        onPick={(target) => {
          // The tab stays mounted, so the next visit starts from the full list.
          if (props.tabRoot === true && query !== "") {
            searchField.setText("");
            setQuery("");
          }
          props.onPick(target);
        }}
        onAddProject={props.onAddProject}
      />
    </View>
  );
}

function ProjectPicker(props: { readonly draft: NewChatDraft }) {
  const m = useMessages();
  const navigation = useNavigation<StackNavigationProp<DetailRoutes>>();
  const { environmentId } = useNewChatContext(props.draft);
  return (
    <ProjectListScreen
      title={m(msg("Choose project"))}
      environmentId={environmentId}
      onPick={(target) => {
        updateNewChat(target);
        navigation.goBack();
      }}
      onAddProject={() =>
        navigation.push("AddProject", environmentId === null ? undefined : { environmentId })
      }
    />
  );
}

/** apps/mobile's NewTaskProject picker: the project groups, searchable, with No project and Add. */
export function NewChatProjectScreen() {
  const draft = useAtomValue(newChatDraftAtom);
  return draft === null ? null : <ProjectPicker draft={draft} />;
}

/** The Projects tab: the same list, where picking a project opens a new thread in it. */
export function ProjectsTabScreen() {
  const m = useMessages();
  return (
    <ProjectListScreen
      title={m(msg("Projects"))}
      environmentId={null}
      tabRoot
      onPick={(target) => {
        beginNewChat();
        updateNewChat(target);
        openNewChatWithDraft();
      }}
      onAddProject={() => openTabDetail("Chats", "AddProject")}
    />
  );
}
