import {
  useEffect,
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
import { lazyPanel } from "../lib/lazyPanel";
import type { ChatComposerHandle } from "./chat/ChatComposer";
import { ThreadContextDragGhost } from "./chat/ThreadContextDragGhost";
import type { CommandPaletteReturnContext } from "./CommandPalette.logic";
import { CommandDialog } from "./ui/command";

const CommandPaletteDialog = lazyPanel(
  async () => ({ default: (await import("./CommandPalette")).CommandPaletteDialog }),
  <LoadingCover />,
);

// Late enough to stay out of the startup's way.
const PRELOAD_DELAY_MS = 2_000;

/** Blocks clicks on the page while the open palette's code loads. */
function LoadingCover() {
  return useCommandPaletteStore((state) => state.open) ? (
    <div className="fixed inset-0 z-50" />
  ) : null;
}

const PALETTE_INPUT = '[data-command-palette] input:not(:disabled):not([aria-hidden="true"])';

/**
 * Hands focus back when code focuses the page behind the open palette; the dialog holds the rest.
 * `inert` would do this too, but Chromium restyles everything under it before the palette paints.
 */
function useKeepFocusInPalette(open: boolean, pageRef: RefObject<HTMLElement | null>) {
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- listens for DOM focus entering the page behind the palette, from before the palette paints
  useLayoutEffect(() => {
    const page = pageRef.current;
    if (!open || !page) return;
    const doc = page.ownerDocument;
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
    // Keys typed while the palette's code loads must not reach the page.
    const active = doc.activeElement;
    if (active instanceof HTMLElement && page.contains(active)) active.blur();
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
  // oxlint-disable-next-line t3code/no-unreasoned-state-sync -- a timer started by mounting loads the palette's code before its first open
  useEffect(() => {
    const timer = setTimeout(CommandPaletteDialog.preload, PRELOAD_DELAY_MS);
    return () => clearTimeout(timer);
  }, []);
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
          <CommandPaletteDialog
            mode={state.mode}
            session={state.session}
            openIntent={state.openIntent}
            setOpen={setOpen}
            openChildSearch={openChildSearch}
            initialContext={state.restoredSearch}
            submenuEscapeRef={submenuEscapeRef}
          />
        ) : null}
      </CommandDialog>
    </ComposerHandleContext>
  );
}
