import { errorDisplayMessage } from "@t3tools/client-runtime/errors";
import {
  groupIconFallbacks,
  pickableProjectGroups,
} from "@t3tools/client-runtime/state/project-grouping";
import { isScratchProject } from "@t3tools/client-runtime/state/projects";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@t3tools/client-runtime/state/runtime";
import type { EnvironmentProject } from "@t3tools/client-runtime/state/shell";
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { StackActions, useFocusEffect, useNavigation } from "@react-navigation/native";
import { msg, part, plural, T, useGT, useMessages } from "gt-react-native";
import { useCallback, useRef, type ReactNode } from "react";
import { Platform, Pressable, View } from "react-native";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { ProjectFavicon } from "../../components/ProjectFavicon";
import { AppActivityIndicator } from "../../components/ui/AppActivityIndicator";
import { SymbolView } from "../../components/ui/AppSymbol";
import { AppText as Text } from "../../components/ui/AppText";
import { Button } from "../../components/ui/Button";
import * as Dialog from "../../components/ui/Dialog";
import { NavigationRow } from "../../components/ui/NavigationRow";
import { ScreenScrollView as ScrollView } from "../../components/ui/ScreenScrollView";
import type { MessageResolver } from "../../i18n/messages";
import { cn } from "../../lib/cn";
import { useServerConfigs } from "../../state/entities";
import { readNewThreadProject } from "../../state/new-thread-project";
import { projectEnvironment } from "../../state/projects";
import { useAtomCommand } from "../../state/use-atom-command";
import { useRemoteConnectionStatus } from "../../state/use-remote-environment-registry";
import { useWorkspaceState } from "../../state/workspace";
import type { WorkspaceState } from "../../state/workspaceModel";
import { runtimeConnectionErrorText } from "../connection/environmentStatusText";
import type { HomeProjectScope } from "../home/homeThreadList";
import {
  filterProjectScopes,
  getProjectScopeSelectionTarget,
  resolveNewTaskScratchOption,
} from "./new-task-project-selection";

function deriveProjectEmptyState(
  catalogState: WorkspaceState,
  resolve: MessageResolver,
): {
  readonly title: string;
  readonly detail: string;
  readonly loading: boolean;
} {
  if (catalogState.isLoadingConnections) {
    return {
      title: resolve(msg("Loading environments")),
      detail: resolve(msg("Checking saved environments on this device.")),
      loading: true,
    };
  }

  if (!catalogState.hasConnections) {
    return {
      title: resolve(msg("No environments connected")),
      detail: resolve(msg("Add an environment before creating a task.")),
      loading: false,
    };
  }

  if (
    (catalogState.connectionState === "available" ||
      catalogState.connectionState === "offline" ||
      catalogState.connectionState === "error" ||
      catalogState.connectionState === "unsupported") &&
    !catalogState.hasLoadedShellSnapshot
  ) {
    return {
      title:
        catalogState.connectionState === "unsupported"
          ? resolve(msg("Client not supported"))
          : resolve(msg("Environment unavailable")),
      detail:
        runtimeConnectionErrorText(catalogState, resolve) ??
        resolve(
          msg(
            "The saved environment is offline. Check the URL or start the environment, then retry.",
          ),
        ),
      loading: false,
    };
  }

  if (
    catalogState.hasConnectingEnvironment &&
    !catalogState.hasLoadedShellSnapshot &&
    catalogState.connectionError === null
  ) {
    return {
      title: resolve(msg("Connecting to environment")),
      detail: resolve(msg("Loading projects from the saved environment.")),
      loading: true,
    };
  }

  return {
    title: resolve(msg("No projects found")),
    detail: resolve(msg("The connected environment did not report any projects.")),
    loading: false,
  };
}

/** The projects a new thread can start in, in the order given, with "No project" above them. */
export function ProjectPickerList(props: {
  readonly projectScopes: ReadonlyArray<HomeProjectScope>;
  readonly preferredEnvironmentId: EnvironmentId | null;
  readonly searchText: string;
  /** Scrolls with the list, above it. */
  readonly header?: ReactNode;
  readonly disabled?: boolean;
  /** `signal` aborts when the user picks again or leaves while "No project" is still opening. */
  readonly onSelectProject: (
    project: EnvironmentProject,
    signal?: AbortSignal,
  ) => void | Promise<void>;
}) {
  const { projectScopes, preferredEnvironmentId, searchText, onSelectProject } = props;
  const disabled = props.disabled === true;
  const gt = useGT();
  const m = useMessages();
  const { state: catalogState } = useWorkspaceState();
  const navigation = useNavigation();
  const insets = useSafeAreaInsets();
  const projectEmptyState = deriveProjectEmptyState(catalogState, m);
  const serverConfigs = useServerConfigs();
  const listScopes = pickableProjectGroups(projectScopes).filter(
    (scope) =>
      !scope.projects.every((project) =>
        isScratchProject(project, serverConfigs.get(project.environmentId)?.scratchWorkspaceRoot),
      ),
  );
  const visibleScopes = filterProjectScopes(listScopes, searchText);
  const { connectedEnvironments } = useRemoteConnectionStatus();
  const connectedEnvironmentIds = new Set(
    connectedEnvironments
      .filter((environment) => environment.connectionState === "connected")
      .map((environment) => environment.environmentId),
  );
  const openScratch = useAtomCommand(projectEnvironment.openScratch, {
    reportFailure: false,
  });
  const scratchOption = disabled
    ? null
    : resolveNewTaskScratchOption({
        environments: connectedEnvironments,
        serverConfigs,
        selectedEnvironmentId: preferredEnvironmentId,
      });
  const canStartScratch = scratchOption?.ready === true;
  const pendingScratchRef = useRef<AbortController | null>(null);
  const cancelPendingScratch = useCallback(() => {
    pendingScratchRef.current?.abort();
    pendingScratchRef.current = null;
  }, []);
  useFocusEffect(useCallback(() => cancelPendingScratch, [cancelPendingScratch]));

  function chooseProject(project: EnvironmentProject): void {
    cancelPendingScratch();
    void onSelectProject(readNewThreadProject(project));
  }

  async function startScratch(): Promise<void> {
    if (!canStartScratch || !scratchOption || pendingScratchRef.current) return;
    const environmentId = scratchOption.environmentId;
    const request = new AbortController();
    pendingScratchRef.current = request;
    const result = await openScratch({ environmentId, input: {} });
    if (request.signal.aborted) return;
    if (result._tag === "Failure") {
      pendingScratchRef.current = null;
      if (!isAtomCommandInterrupted(result)) {
        const error = squashAtomCommandFailure(result);
        Dialog.alert(
          gt`Could not start without a project`,
          errorDisplayMessage(error, m) ??
            gt`The folder for threads without a project could not be created.`,
        );
      }
      return;
    }
    await onSelectProject(result.value, request.signal);
    if (pendingScratchRef.current === request) pendingScratchRef.current = null;
  }

  return (
    <ScrollView
      contentInsetAdjustmentBehavior="automatic"
      showsVerticalScrollIndicator={false}
      keyboardShouldPersistTaps="handled"
      keyboardDismissMode="on-drag"
      className="flex-1"
      contentContainerStyle={{
        gap: Platform.OS === "android" ? 8 : 12,
        paddingBottom: Math.max(insets.bottom, 18) + 18,
        paddingHorizontal: Platform.OS === "android" ? 16 : 20,
        paddingTop: Platform.OS === "android" ? 16 : 8,
        ...(Platform.OS === "android" && visibleScopes.length === 0 && !props.header
          ? { flexGrow: 1, justifyContent: "center" as const }
          : {}),
      }}
    >
      {props.header}
      {scratchOption !== null && listScopes.length > 0 ? (
        Platform.OS === "android" ? (
          <View collapsable={false} className="overflow-hidden rounded-[28px] bg-grouped-card">
            <NavigationRow
              className="bg-grouped-card"
              title={gt`No project`}
              subtitle={gt`Start a task without a project`}
              disabled={!canStartScratch}
              onPress={() => void startScratch()}
              leading={
                <SymbolView
                  name="text.bubble"
                  size={22}
                  tintColorClassName="accent-icon-muted"
                  type="monochrome"
                />
              }
            />
          </View>
        ) : (
          <View collapsable={false} className="overflow-hidden rounded-[24px] bg-grouped-card">
            <Pressable
              accessibilityRole="button"
              accessibilityLabel={gt`No project`}
              disabled={!canStartScratch}
              onPress={() => void startScratch()}
              className={cn(
                "flex-row items-center gap-3 bg-grouped-card px-4 py-3.5",
                !canStartScratch && "opacity-45",
              )}
            >
              <View className="h-7 w-7 items-center justify-center">
                <SymbolView
                  name="text.bubble"
                  size={18}
                  tintColorClassName="accent-icon-muted"
                  type="monochrome"
                />
              </View>
              <View className="min-w-0 flex-1">
                <Text className="text-base font-t3-bold leading-snug">
                  <T>No project</T>
                </Text>
                <Text className="text-xs leading-snug text-foreground-muted" numberOfLines={1}>
                  <T>Start a task without a project</T>
                </Text>
              </View>
              <SymbolView
                name="chevron.right"
                size={14}
                tintColorClassName="accent-chevron"
                type="monochrome"
              />
            </Pressable>
          </View>
        )
      ) : null}
      {listScopes.length === 0 ? (
        <View
          collapsable={false}
          className={cn(
            "items-center gap-3 px-6 py-8",
            Platform.OS !== "android" && "rounded-[24px] bg-grouped-card",
          )}
        >
          {projectEmptyState.loading ? (
            <AppActivityIndicator colorClassName="accent-icon-muted" />
          ) : null}
          <Text className="text-center text-lg font-t3-bold text-foreground">
            {projectEmptyState.title}
          </Text>
          <Text className="text-center text-sm leading-normal text-foreground-muted">
            {projectEmptyState.detail}
          </Text>
          {Platform.OS === "android" ? (
            <>
              <View>
                <Button
                  label={
                    catalogState.hasReadyEnvironment ? gt`Add new project` : gt`Add environment`
                  }
                  tone="primary"
                  onPress={() =>
                    catalogState.hasReadyEnvironment
                      ? navigation.dispatch(StackActions.push("AddProject"))
                      : navigation.navigate("ConnectionsNew")
                  }
                />
              </View>
              {canStartScratch ? (
                <View>
                  <Button
                    label={gt`Start without a project`}
                    tone="secondary"
                    onPress={() => void startScratch()}
                  />
                </View>
              ) : null}
            </>
          ) : !catalogState.hasReadyEnvironment ? (
            <View className="mt-1">
              <Button
                label={gt`Add environment`}
                tone="primary"
                onPress={() => navigation.navigate("ConnectionsNew")}
              />
            </View>
          ) : (
            <>
              <View className="mt-1">
                <Button
                  label={gt`Add new project`}
                  tone="primary"
                  onPress={() => navigation.dispatch(StackActions.push("AddProject"))}
                />
              </View>
              {canStartScratch ? (
                <View>
                  <Button
                    label={gt`Start without a project`}
                    tone="secondary"
                    onPress={() => void startScratch()}
                  />
                </View>
              ) : null}
            </>
          )}
        </View>
      ) : visibleScopes.length === 0 ? (
        <View className="items-center gap-2 px-6 py-8">
          <Text className="text-center text-lg font-t3-bold text-foreground">
            <T>No matching projects</T>
          </Text>
          <Text className="text-center text-sm leading-normal text-foreground-muted">
            <T>Try a different project name or workspace path.</T>
          </Text>
        </View>
      ) : (
        <View
          collapsable={false}
          className={
            Platform.OS === "android"
              ? "overflow-hidden rounded-[28px] bg-grouped-card"
              : "overflow-hidden rounded-[24px] bg-grouped-card"
          }
        >
          {visibleScopes.map((scope, scopeIndex) => {
            const hasMultipleProjects = scope.projects.length > 1;
            const selectionTarget = getProjectScopeSelectionTarget(
              scope,
              preferredEnvironmentId,
              connectedEnvironmentIds,
            );
            if (Platform.OS === "android") {
              return (
                <NavigationRow
                  className="bg-grouped-card"
                  key={scope.key}
                  title={scope.title}
                  subtitle={
                    hasMultipleProjects
                      ? gt`${plural(
                          { count: scope.projects.length },
                          {
                            other: part`${{ count: scope.projects.length }} workspaces`,
                          },
                        )}`
                      : selectionTarget.workspaceRoot
                  }
                  subtitleNumberOfLines={1}
                  subtitleEllipsizeMode="middle"
                  disabled={disabled}
                  onPress={() => chooseProject(selectionTarget)}
                  leading={
                    <ProjectFavicon
                      environmentId={scope.representative.environmentId}
                      faviconPath={scope.representative.faviconPath}
                      projectIcon={scope.representative.projectIcon}
                      size={24}
                      projectTitle={scope.representative.title}
                      workspaceRoot={scope.representative.workspaceRoot}
                      fallbackProjects={groupIconFallbacks(scope.projects, scope.representative)}
                    />
                  }
                />
              );
            }
            return (
              <View
                key={scope.key}
                className={cn(scopeIndex > 0 && "border-t border-border-subtle")}
              >
                <Pressable
                  accessibilityRole="button"
                  accessibilityLabel={scope.title}
                  disabled={disabled}
                  onPress={() => chooseProject(selectionTarget)}
                  className="flex-row items-center gap-3 bg-grouped-card px-4 py-3.5"
                >
                  <View className="h-7 w-7 items-center justify-center">
                    <ProjectFavicon
                      environmentId={scope.representative.environmentId}
                      faviconPath={scope.representative.faviconPath}
                      projectIcon={scope.representative.projectIcon}
                      size={20}
                      projectTitle={scope.representative.title}
                      workspaceRoot={scope.representative.workspaceRoot}
                      fallbackProjects={groupIconFallbacks(scope.projects, scope.representative)}
                    />
                  </View>
                  <View className="min-w-0 flex-1">
                    <Text className={cn("text-base leading-snug", "font-t3-bold")}>
                      {scope.title}
                    </Text>
                    <Text
                      className="text-xs leading-snug text-foreground-muted"
                      ellipsizeMode="middle"
                      numberOfLines={1}
                    >
                      {hasMultipleProjects
                        ? gt`${plural(
                            { count: scope.projects.length },
                            {
                              other: part`${{ count: scope.projects.length }} workspaces`,
                            },
                          )}`
                        : selectionTarget.workspaceRoot}
                    </Text>
                  </View>
                  <SymbolView
                    name="chevron.right"
                    size={14}
                    tintColorClassName="accent-chevron"
                    type="monochrome"
                  />
                </Pressable>
              </View>
            );
          })}
        </View>
      )}
    </ScrollView>
  );
}
