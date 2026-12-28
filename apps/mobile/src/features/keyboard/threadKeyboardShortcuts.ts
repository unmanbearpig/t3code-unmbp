import { scopedThreadKey } from "../../lib/scopedEntities";
const THREAD_NAVIGATION_COMMANDS = [
  ...THREAD_JUMP_KEYBINDING_COMMANDS,
  "thread.previous",
  "thread.next",
] as const;
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import {
  createThreadJumpHints,
  threadJumpHintLabels,
} from "@t3tools/client-runtime/thread-jump-hints";
import { THREAD_JUMP_KEYBINDING_COMMANDS } from "@t3tools/contracts/keybindings";
import { useSyncExternalStore } from "react";

import type { PendingNewTask } from "../../state/pending-new-tasks-model";
import type { ThreadListRowItem } from "../threads/threadList";
import {
  useHardwareKeyboardCommand,
  type HardwareKeyboardCommand,
} from "./hardwareKeyboardCommands";

type ThreadShortcutListItem = ThreadListRowItem | { readonly type: "list-show-more" };
type ThreadJumpListItem = Extract<ThreadShortcutListItem, { type: "list-thread" | "list-pending" }>;

export const threadJumpHints = createThreadJumpHints();

export function threadJumpIndex(command: HardwareKeyboardCommand) {
  return THREAD_JUMP_KEYBINDING_COMMANDS.findIndex((candidate) => candidate === command);
}

function threadJumpItems(items: ReadonlyArray<ThreadShortcutListItem>) {
  return items.filter(
    (item): item is ThreadJumpListItem =>
      item.type === "list-thread" || item.type === "list-pending",
  );
}

export function threadJumpTarget(
  items: ReadonlyArray<ThreadShortcutListItem>,
  command: HardwareKeyboardCommand,
) {
  const index = threadJumpIndex(command);
  if (index < 0) return null;
  const jumpItems = threadJumpItems(items);
  const key = threadJumpHints.order(jumpItems.map((item) => item.key))[index];
  return jumpItems.find((item) => item.key === key) ?? null;
}

/**
 * Opens the row a thread jump shortcut names, and returns each row's hint by key while the jump
 * modifier is held, or null.
 */
export function useThreadJumpShortcuts(
  items: ReadonlyArray<ThreadShortcutListItem>,
  listVisible: boolean,
  onSelectThread: (thread: EnvironmentThreadShell) => void,
  onSelectPendingTask: (pendingTask: PendingNewTask) => void,
  currentThreadKey: string | null = null,
): ReadonlyMap<string, string> | null {
  const jumpToThread = (command: HardwareKeyboardCommand) => {
    if (command === "thread.next" || command === "thread.previous") {
      const threads = items.flatMap((item) =>
        item.type === "list-thread" ? [item.item.thread] : [],
      );
      const currentIndex = threads.findIndex(
        (thread) => scopedThreadKey(thread.environmentId, thread.id) === currentThreadKey,
      );
      const thread =
        threads[
          currentIndex < 0
            ? command === "thread.next"
              ? 0
              : threads.length - 1
            : currentIndex + (command === "thread.next" ? 1 : -1)
        ];
      if (thread !== undefined) onSelectThread(thread);
      return true;
    }
    const target = threadJumpTarget(items, command);
    if (!target) return false;
    if (target.type === "list-thread") onSelectThread(target.item.thread);
    else onSelectPendingTask(target.pendingTask);
    return true;
  };
  useHardwareKeyboardCommand(THREAD_NAVIGATION_COMMANDS, jumpToThread);
  const hintsVisible = useSyncExternalStore(
    threadJumpHints.subscribe,
    threadJumpHints.getSnapshot,
    threadJumpHints.getSnapshot,
  );
  // A thread can cover the active list and still accept jumps. Only a visible list sets the badges.
  if (!listVisible || !hintsVisible) return null;
  return threadJumpHintLabels(
    threadJumpHints.order(threadJumpItems(items).map((item) => item.key)),
    process.env.EXPO_OS === "ios" ? "ios" : "android",
  );
}
