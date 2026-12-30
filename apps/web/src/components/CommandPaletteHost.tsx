import {
  lazy,
  Suspense,
  useLayoutEffect,
  useRef,
  useState,
  type ReactNode,
  type RefObject,
} from "react";

import {
  dispatchCommandPalette,
  getCommandPaletteReturnFocus,
  isCommandPalettePopupMounted,
  useCommandPaletteMount,
  useCommandPaletteStore,
} from "../commandPaletteStore";
import { ComposerHandleContext } from "../composerHandleContext";
import type { ChatComposerHandle } from "./chat/ChatComposer";
import { ThreadContextDragGhost } from "./chat/ThreadContextDragGhost";
import type { CommandPaletteReturnContext } from "./CommandPalette.logic";
import { CommandDialog } from "./ui/command";

const LazyCommandPaletteDialog = lazy(() =>
  import("./CommandPalette").then((module) => ({
    default: module.CommandPaletteDialog,
  })),
);

const PALETTE_INPUT = '[data-command-palette] input:not(:disabled):not([aria-hidden="true"])';

/**
 * Hands focus back when the page behind the open palette takes it, as a composer or a terminal
 * can from code. The dialog itself holds Tab, clicks and screen readers. `inert` on the page would
 * cover this too, but Chromium restyles every element under it before the palette can paint.
 */
function useKeepFocusInPalette(open: boolean, pageRef: RefObject<HTMLElement | null>) {
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- listens for DOM focus entering the page behind the palette, from before the palette paints
  useLayoutEffect(() => {
    const page = pageRef.current;
    if (!open || !page) return;
    const doc = page.ownerDocument;
    const active = doc.activeElement;
    // Keys typed while the palette's code loads must not reach the page.
    if (active instanceof HTMLElement && page.contains(active)) active.blur();
    const onFocusIn = (event: FocusEvent) => {
      const from = event.relatedTarget;
      const back =
        from instanceof HTMLElement && from.closest("[data-command-palette]")
          ? from
          : doc.querySelector<HTMLElement>(PALETTE_INPUT);
      if (back) back.focus({ preventScroll: true });
      else if (event.target instanceof HTMLElement) event.target.blur();
    };
    page.addEventListener("focusin", onFocusIn);
    return () => page.removeEventListener("focusin", onFocusIn);
  }, [open, pageRef]);
}

export function CommandPalette({ children }: { children: ReactNode }) {
  useCommandPaletteMount();
  const state = useCommandPaletteStore();
  const [dialogMounted, setDialogMounted] = useState(state.open);
  if (state.open && !dialogMounted) {
    setDialogMounted(true);
  }
  const setOpen = (open: boolean) => dispatchCommandPalette({ _tag: "SetOpen", open });
  const openChildSearch = (mode: "files" | "content", context: CommandPaletteReturnContext) =>
    dispatchCommandPalette({ _tag: "OpenChildSearch", mode, context });
  const composerHandleRef = useRef<ChatComposerHandle | null>(null);
  const submenuEscapeRef = useRef<(() => boolean) | null>(null);
  const pageRef = useRef<HTMLDivElement>(null);
  useKeepFocusInPalette(state.open, pageRef);

  return (
    <ComposerHandleContext value={composerHandleRef}>
      <ThreadContextDragGhost />
      <CommandDialog
        open={state.open}
        onOpenChange={(open, eventDetails) => {
          // Held Escape emits repeat keydowns; only a fresh press should step back or close.
          if (!open && eventDetails.reason === "escape-key" && eventDetails.event.repeat) {
            eventDetails.cancel();
            return;
          }
          if (!open && eventDetails.reason === "escape-key" && state.mode !== "command") {
            eventDetails.cancel();
            dispatchCommandPalette({ _tag: "BackToCommand" });
            return;
          }
          if (
            !open &&
            eventDetails.reason === "escape-key" &&
            state.mode === "command" &&
            submenuEscapeRef.current?.()
          ) {
            eventDetails.cancel();
            return;
          }
          const closedBeforePopupMounted = !open && !isCommandPalettePopupMounted();
          setOpen(open);
          if (closedBeforePopupMounted) {
            requestAnimationFrame(() => {
              if (useCommandPaletteStore.getState().open || isCommandPalettePopupMounted()) return;
              const target = getCommandPaletteReturnFocus();
              if (target instanceof HTMLElement && target.isConnected) {
                target.focus();
              }
            });
          }
        }}
      >
        <div ref={pageRef} className="contents">
          {children}
        </div>
        {dialogMounted ? (
          <Suspense fallback={null}>
            <LazyCommandPaletteDialog
              mode={state.mode}
              session={state.session}
              openIntent={state.openIntent}
              setOpen={setOpen}
              openChildSearch={openChildSearch}
              initialContext={state.restoredSearch}
              submenuEscapeRef={submenuEscapeRef}
            />
          </Suspense>
        ) : null}
      </CommandDialog>
    </ComposerHandleContext>
  );
}
