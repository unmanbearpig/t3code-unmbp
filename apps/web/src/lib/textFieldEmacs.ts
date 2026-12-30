import { isLeaderShortcutEvent } from "../appShortcutEvents";
import { composerEmacsAction, type EditingKeyEvent } from "./composerEmacsShortcuts";

type TextField = HTMLInputElement | HTMLTextAreaElement;

const isSecret = (field: TextField) =>
  field.type === "password" || field.hasAttribute("data-secret-input");

const graphemes = new Intl.Segmenter(undefined, { granularity: "grapheme" });

function lineStartAt(text: string, position: number) {
  return text.slice(0, position).lastIndexOf("\n") + 1;
}

function characterPosition(text: string, position: number, direction: -1 | 1) {
  const lineStart = lineStartAt(text, position);
  const nextBreak = text.indexOf("\n", position);
  const lineEnd = nextBreak === -1 ? text.length : nextBreak;
  if (direction === -1) {
    if (position === lineStart) return Math.max(0, position - 1);
    return lineStart + [...graphemes.segment(text.slice(lineStart, position))].at(-1)!.index;
  }
  if (position === lineEnd) return Math.min(text.length, position + 1);
  const [segment] = graphemes.segment(text.slice(position, lineEnd));
  return position + segment!.segment.length;
}

function wordPosition(text: string, position: number, direction: -1 | 1) {
  const match =
    direction === -1
      ? /[\p{L}\p{M}\p{N}_]+[^\p{L}\p{M}\p{N}_]*$/u.exec(text.slice(0, position))
      : /^[^\p{L}\p{M}\p{N}_]*[\p{L}\p{M}\p{N}_]+/u.exec(text.slice(position));
  if (!match) return direction === -1 ? 0 : text.length;
  return direction === -1 ? match.index : position + match[0].length;
}

function moveLine(
  field: TextField,
  head: number,
  direction: -1 | 1,
  extend: boolean,
  select: (position: number) => void,
) {
  // Chromium's selection follows soft-wrapped lines inside a textarea.
  const { selectionStart, selectionEnd, value } = field;
  field.ownerDocument
    .getSelection()
    ?.modify?.(extend ? "extend" : "move", direction === -1 ? "backward" : "forward", "line");
  if (field.selectionStart !== selectionStart || field.selectionEnd !== selectionEnd) return;

  const lineStart = lineStartAt(value, head);
  const targetStart =
    direction === -1
      ? lineStart === 0
        ? -1
        : lineStartAt(value, lineStart - 1)
      : value.indexOf("\n", head) + 1 || -1;
  if (targetStart === -1) return;
  const targetBreak = value.indexOf("\n", targetStart);
  const targetEnd = targetBreak === -1 ? value.length : targetBreak;
  select(Math.min(targetStart + head - lineStart, targetEnd));
}

/** Browsers scroll to a scripted caret only when the field gains focus. */
function revealCaret(field: TextField) {
  if (field.scrollHeight <= field.clientHeight && field.scrollWidth <= field.clientWidth) {
    return;
  }
  // Fields commit, close, or select all on these events, and focus never really moves.
  const listeners = new AbortController();
  const stop = (event: Event) => event.stopImmediatePropagation();
  for (const type of ["blur", "focusout", "focus", "focusin", "change"]) {
    field.ownerDocument.defaultView?.addEventListener(type, stop, {
      capture: true,
      signal: listeners.signal,
    });
  }
  field.blur();
  field.focus();
  listeners.abort();
}

/** Native editing keeps browser undo and React's controlled value in sync. */
function replaceRange(field: TextField, from: number, to: number, text: string) {
  if (from === to && !text) return;
  field.setSelectionRange(from, to);
  const document = field.ownerDocument;
  if (text ? document.execCommand("insertText", false, text) : document.execCommand("delete")) {
    return;
  }
  field.setRangeText(text, from, to, "end");
  field.dispatchEvent(new InputEvent("input", { bubbles: true }));
}

/** Plain-text counterpart of the composer's Emacs handler; the kill buffer belongs to the caller. */
export function createTextFieldEmacsHandler() {
  let killed = "";
  let afterKill: { field: TextField; value: string; position: number } | null = null;
  return (event: KeyboardEvent, field: TextField): boolean => {
    const action = composerEmacsAction(event);
    if (!action || field.readOnly || field.disabled) {
      afterKill = null;
      return false;
    }
    const { value } = field;
    const start = field.selectionStart ?? 0;
    const end = field.selectionEnd ?? start;
    const backward = field.selectionDirection === "backward";
    const head = backward ? start : end;
    const anchor = backward ? end : start;
    const extend = event.shiftKey && event.key !== "<" && event.key !== ">";
    const lineStart = lineStartAt(value, head);
    const lineBreak = value.indexOf("\n", head);
    const lineEnd = lineBreak === -1 ? value.length : lineBreak;
    const previousKill = afterKill;
    afterKill = null;

    const move = (position: number) => {
      if (extend) {
        field.setSelectionRange(
          Math.min(anchor, position),
          Math.max(anchor, position),
          position < anchor ? "backward" : "forward",
        );
      } else {
        field.setSelectionRange(position, position);
      }
    };
    const kill = (target: number) => {
      const from = start === end ? Math.min(head, target) : start;
      const to = start === end ? Math.max(head, target) : end;
      if (from === to) return;
      const text = value.slice(from, to);
      replaceRange(field, from, to, "");
      // A secret must not become yankable into a visible field.
      if (isSecret(field)) return;
      const continues =
        previousKill?.field === field &&
        previousKill.value === value &&
        previousKill.position === head;
      if (!continues) killed = text;
      else killed = target < head ? text + killed : killed + text;
      afterKill = { field: field, value: field.value, position: from };
    };

    switch (action) {
      case "lineStart":
        move(lineStart);
        break;
      case "lineEnd":
        move(lineEnd);
        break;
      case "backward":
        move(start !== end && !extend ? start : characterPosition(value, head, -1));
        break;
      case "forward":
        move(start !== end && !extend ? end : characterPosition(value, head, 1));
        break;
      case "wordBackward":
        move(wordPosition(value, head, -1));
        break;
      case "wordForward":
        move(wordPosition(value, head, 1));
        break;
      case "previousLine":
      case "nextLine":
        moveLine(field, head, action === "previousLine" ? -1 : 1, extend, move);
        break;
      case "documentStart":
        move(0);
        break;
      case "documentEnd":
        move(value.length);
        break;
      case "backspace":
        replaceRange(field, start === end ? characterPosition(value, head, -1) : start, end, "");
        break;
      case "delete":
        replaceRange(field, start, start === end ? characterPosition(value, head, 1) : end, "");
        break;
      case "killStart":
        kill(lineStart);
        break;
      case "killEnd":
        // At the end of a line, Ctrl-K kills the newline and joins lines.
        kill(head === lineEnd ? Math.min(value.length, head + 1) : lineEnd);
        break;
      case "killWordBackward":
        kill(wordPosition(value, head, -1));
        break;
      case "killWordForward":
        kill(wordPosition(value, head, 1));
        break;
      case "yank":
        if (killed) replaceRange(field, start, end, killed);
        break;
      case "newline":
        replaceRange(field, start, end, "\n");
        break;
      case "openLine":
        replaceRange(field, start, end, "\n");
        field.setSelectionRange(start, start);
        break;
      case "transpose": {
        if (start !== end) break;
        const middle = head === lineEnd ? characterPosition(value, head, -1) : head;
        if (middle <= lineStart || head === lineStart) break;
        const from = characterPosition(value, middle, -1);
        const to = characterPosition(value, middle, 1);
        replaceRange(field, from, to, value.slice(middle, to) + value.slice(from, middle));
        break;
      }
    }
    revealCaret(field);
    // Claim even a no-op so an app or browser shortcut cannot run.
    event.preventDefault();
    event.stopPropagation();
    return true;
  };
}

const TEXT_INPUT_TYPES = new Set(["text", "search", "url", "tel", "password"]);
const MULTILINE_ACTIONS = new Set(["previousLine", "nextLine", "newline", "openLine"]);
let isEnabled = () => false;

/** Capture-phase app shortcuts yield to these keys in every plain text field. */
export function isTextFieldEmacsShortcut(
  event: EditingKeyEvent,
  target: EventTarget | null | undefined,
): target is TextField {
  const action = composerEmacsAction(event);
  if (!action || event.keyCode === 229 || !isEnabled() || isLeaderShortcutEvent(event)) {
    return false;
  }
  if (typeof HTMLInputElement === "undefined") return false;
  if (target instanceof HTMLInputElement) {
    // Lists beside a single-line field keep their own up and down keys.
    if (!TEXT_INPUT_TYPES.has(target.type) || MULTILINE_ACTIONS.has(action)) return false;
    if (event.key === "ArrowUp" || event.key === "ArrowDown") return false;
  } else if (!(target instanceof HTMLTextAreaElement)) {
    return false;
  }
  return (
    !target.readOnly &&
    !target.disabled &&
    !target.closest(
      "[data-keybinding-capture], [data-terminal-owner], [data-remote-keyboard], .t3-ghostty-input",
    )
  );
}

export function installTextFieldEmacsEditing(target: Window, enabled: () => boolean): () => void {
  isEnabled = enabled;
  const handle = createTextFieldEmacsHandler();
  const onKeyDown = (event: KeyboardEvent) => {
    const field = event.target;
    if (event.defaultPrevented || !isTextFieldEmacsShortcut(event, field)) return;
    handle(event, field);
  };
  target.addEventListener("keydown", onKeyDown, true);
  return () => {
    target.removeEventListener("keydown", onKeyDown, true);
    isEnabled = () => false;
  };
}
