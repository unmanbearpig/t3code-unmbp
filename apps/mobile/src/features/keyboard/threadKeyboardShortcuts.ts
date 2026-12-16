import { scopedThreadKey } from "../../lib/scopedEntities";
const THREAD_NAVIGATION_COMMANDS = [
  ...THREAD_JUMP_KEYBINDING_COMMANDS,
  "thread.previous",
  "thread.next",
] as const;
import type { EnvironmentThreadShell } from "@t3tools/client-runtime/state/shell";
import { THREAD_JUMP_KEYBINDING_COMMANDS } from "@t3tools/contracts";

import type { PendingNewTask } from "../../state/pending-new-tasks-model";
import type { ThreadListRowItem } from "../threads/threadList";
import {
  useHardwareKeyboardCommand,
  type HardwareKeyboardCommand,
} from "./hardwareKeyboardCommands";

type ThreadShortcutListItem = ThreadListRowItem | { readonly type: "list-show-more" };

export function threadJumpIndex(command: HardwareKeyboardCommand) {
  return THREAD_JUMP_KEYBINDING_COMMANDS.findIndex((candidate) => candidate === command);
}

export function threadJumpTarget(
  items: ReadonlyArray<ThreadShortcutListItem>,
  command: HardwareKeyboardCommand,
) {
  let index = threadJumpIndex(command);
  if (index < 0) return null;
  for (const item of items) {
    if (item.type !== "list-thread" && item.type !== "list-pending") continue;
    if (index-- === 0) return item;
  }
  return null;
}

export function useThreadJumpShortcuts(
  items: ReadonlyArray<ThreadShortcutListItem>,
  onSelectThread: (thread: EnvironmentThreadShell) => void,
  onSelectPendingTask: (pendingTask: PendingNewTask) => void,
  currentThreadKey: string | null = null,
) {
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
    if (target?.type === "list-thread") onSelectThread(target.item.thread);
    if (target?.type === "list-pending") onSelectPendingTask(target.pendingTask);
    return true;
  };
  useHardwareKeyboardCommand(THREAD_NAVIGATION_COMMANDS, jumpToThread);
}
