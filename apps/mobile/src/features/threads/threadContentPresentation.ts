/* oxlint-disable t3code/no-untranslated-copy -- [unmbp] fork-only copy has no entries in the upstream translation catalogs. */
import { type EnvironmentConnectionPhase } from "@t3tools/client-runtime/connection";
import type { EnvironmentThreadStatus } from "@t3tools/client-runtime/state/threads";
import { type M, mSource, msg } from "gt-react-native";

import type { MessageResolver } from "../../i18n/messages";

export type ThreadContentPresentation =
  | { readonly kind: "ready" }
  | { readonly kind: "loading" }
  | {
      readonly kind: "unavailable";
      readonly title: string;
      readonly detail?: string;
    };

// Shared so the thread screen's props keep their identity across renders.
export const THREAD_CONTENT_READY: ThreadContentPresentation = { kind: "ready" };
const THREAD_CONTENT_LOADING: ThreadContentPresentation = { kind: "loading" };

export function projectThreadContentPresentation(
  input: {
    readonly hasDetail: boolean;
    readonly detailError: string | null;
    readonly detailDeleted: boolean;
    readonly connectionState: EnvironmentConnectionPhase;
    readonly connectionError?: string | null;
    readonly resolve?: MessageResolver;
  },
  m: M = mSource,
): ThreadContentPresentation {
  const resolve = input.resolve ?? m;
  if (input.hasDetail) {
    return THREAD_CONTENT_READY;
  }
  if (input.detailDeleted) {
    return {
      kind: "unavailable",
      title: resolve(msg("Thread unavailable")),
      detail: resolve(msg("This thread was deleted or is no longer available.")),
    };
  }
  // An uncached thread has no conversation to render while its environment
  // reconnects. Keep the connection state in the feed as well as the floating pill.
  if (input.connectionState === "connecting" || input.connectionState === "reconnecting") {
    return input.connectionError != null
      ? {
          kind: "unavailable",
          title: "Could not connect. Retrying...",
          detail: input.connectionError,
        }
      : {
          kind: "unavailable",
          title: input.connectionState === "connecting" ? "Connecting..." : "Reconnecting...",
        };
  }
  if (input.connectionState === "error" && input.connectionError != null) {
    return {
      kind: "unavailable",
      title: "Could not connect",
      detail: input.connectionError,
    };
  }
  if (input.detailError !== null) {
    return {
      kind: "unavailable",
      title: resolve(msg("Could not load conversation")),
      detail: input.detailError,
    };
  }
  if (input.connectionState === "connected") {
    return THREAD_CONTENT_LOADING;
  }
  return {
    kind: "unavailable",
    title: resolve(msg("Messages not cached")),
    detail: resolve(msg("Reconnect this environment to load the conversation.")),
  };
}

export function threadSyncStatusLabel(
  status: EnvironmentThreadStatus,
  presentation: ThreadContentPresentation["kind"],
  hasError: boolean,
  resolve: MessageResolver = mSource,
): string | null {
  if (status !== "empty" && status !== "cached" && status !== "synchronizing") return null;
  if (presentation === "ready") {
    return hasError ? resolve(msg("Could not sync messages")) : resolve(msg("Syncing messages…"));
  }
  return presentation === "loading" ? resolve(msg("Loading messages…")) : null;
}
