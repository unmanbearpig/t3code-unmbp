/* oxlint-disable t3code/no-untranslated-copy -- [unmbp] fork-only copy has no entries in the upstream translation catalogs. */
import type { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { TerminalEditor } from "@t3tools/contracts/externalTerminal";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { useEffect, useEffectEvent, useState } from "react";

import { externalTerminalCandidateUrls } from "../lib/externalTerminal";
import { useRemoteOpenState } from "../remoteOpen";
import { useProjects } from "../state/entities";
import { useEnvironmentPresentation } from "../state/presentation";
import { useHandleNewThread } from "./useHandleNewThread";
import { useLocalStorage } from "./useLocalStorage";
import { useClientSettings } from "./useSettings";
import { stackedThreadToast, toastManager } from "../components/ui/toast";

const PREFER_TERMINAL_KEY = "t3code:open-in-terminal";

export function useExternalTerminal() {
  const { activeDraftThread, activeThread } = useHandleNewThread();
  const projects = useProjects();
  const environmentId = activeThread?.environmentId ?? activeDraftThread?.environmentId ?? null;
  const projectId = activeThread?.projectId ?? activeDraftThread?.projectId ?? null;
  const project = projects.find(
    (project) => project.environmentId === environmentId && project.id === projectId,
  );
  const cwd = project
    ? (activeThread?.worktreePath ?? activeDraftThread?.worktreePath ?? project.workspaceRoot)
    : null;
  return useExternalTerminalAt(environmentId, cwd);
}

// Existing preferences use true for a shell and false for the GUI editor.
const TerminalChoice = Schema.Union([Schema.Boolean, TerminalEditor]);
export function useTerminalChoice() {
  return useLocalStorage(PREFER_TERMINAL_KEY, true, TerminalChoice);
}

/** Opens a directory in a terminal window on this computer, over SSH when it is on another one. */
export function useExternalTerminalAt(environmentId: EnvironmentId | null, cwd: string | null) {
  const remote = useRemoteOpenState(environmentId);
  const { presentation } = useEnvironmentPresentation(environmentId);
  const connectionTarget = presentation?.entry.target ?? null;
  const profile = presentation ? Option.getOrNull(presentation.entry.profile) : null;
  const httpBaseUrl = profile?._tag === "BearerConnectionProfile" ? profile.httpBaseUrl : null;
  const directEndpoints = presentation?.serverConfig?.directEndpoints;
  const hasPresentation = presentation !== null;
  const candidateUrls = externalTerminalCandidateUrls({
    target: connectionTarget,
    httpBaseUrl,
    directEndpoints,
  });
  const target =
    environmentId !== null && hasPresentation ? { environmentId, candidateUrls } : null;
  const terminal = useClientSettings((settings) => settings.externalTerminal);
  const probe = window.desktopBridge?.isLocalTerminalEnvironment;
  const launch = window.desktopBridge?.openInTerminal;
  const [locality, setLocality] = useState<{
    key: string;
    available: boolean;
  } | null>(null);

  const targetKey = target === null ? null : JSON.stringify(target);
  const readTarget = useEffectEvent(() => target);

  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- probes the native desktop terminal and ignores responses after unmount
  useEffect(() => {
    const currentTarget = readTarget();
    if (targetKey === null || currentTarget === null || probe === undefined || launch === undefined)
      return;
    let cancelled = false;
    void probe(currentTarget).then(
      (available) => {
        if (!cancelled) setLocality({ key: targetKey, available });
      },
      () => {
        if (!cancelled) setLocality({ key: targetKey, available: false });
      },
    );
    return () => {
      cancelled = true;
    };
  }, [targetKey, probe, launch]);

  const available =
    cwd !== null &&
    target !== null &&
    probe !== undefined &&
    launch !== undefined &&
    (remote.mode === "remote-links" ||
      (locality?.key === targetKey && locality?.available === true));

  const reportError = (error: unknown) => {
    toastManager.add(
      stackedThreadToast({
        type: "error",
        title: "Unable to open terminal",
        description: error instanceof Error ? error.message : "The desktop terminal launch failed.",
      }),
    );
  };
  const open = async (editor?: TerminalEditor): Promise<boolean> => {
    if (!available || target === null || cwd === null || launch === undefined) return false;
    try {
      const { host, username } = remote.mode === "remote-links" ? remote.host : {};
      const result = await launch({
        ...target,
        cwd,
        terminal,
        ...(editor ? { editor } : {}),
        ...(host === undefined
          ? {}
          : { ssh: { host, ...(username === undefined ? {} : { username }) } }),
      });
      if (result.error) reportError(new Error(result.error));
      return result.opened;
    } catch (error) {
      reportError(error);
      return false;
    }
  };

  return { available, open };
}
