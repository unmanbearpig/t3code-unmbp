import { composerEmacsAction } from "./composerEmacsShortcuts";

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
  textarea: HTMLTextAreaElement,
  head: number,
  direction: -1 | 1,
  extend: boolean,
  select: (position: number) => void,
) {
  // Chromium's selection follows soft-wrapped lines inside a textarea.
  const { selectionStart, selectionEnd, value } = textarea;
  textarea.ownerDocument
    .getSelection()
    ?.modify?.(extend ? "extend" : "move", direction === -1 ? "backward" : "forward", "line");
  if (textarea.selectionStart !== selectionStart || textarea.selectionEnd !== selectionEnd) return;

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
function revealCaret(textarea: HTMLTextAreaElement) {
  if (textarea.scrollHeight <= textarea.clientHeight) return;
  textarea.blur();
  textarea.focus();
}

/** Native editing keeps browser undo and React's controlled value in sync. */
function replaceRange(textarea: HTMLTextAreaElement, from: number, to: number, text: string) {
  if (from === to && !text) return;
  textarea.setSelectionRange(from, to);
  const document = textarea.ownerDocument;
  if (text ? document.execCommand("insertText", false, text) : document.execCommand("delete")) {
    return;
  }
  textarea.setRangeText(text, from, to, "end");
  textarea.dispatchEvent(new InputEvent("input", { bubbles: true }));
}

/** Plain-text counterpart of the composer's Emacs handler; the kill buffer belongs to one textarea. */
export function createTextareaEmacsHandler() {
  let killed = "";
  let afterKill: { value: string; position: number } | null = null;
  return (event: KeyboardEvent, textarea: HTMLTextAreaElement): boolean => {
    const action = composerEmacsAction(event);
    if (!action || textarea.readOnly || textarea.disabled) {
      afterKill = null;
      return false;
    }
    const { value, selectionStart: start, selectionEnd: end } = textarea;
    const backward = textarea.selectionDirection === "backward";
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
        textarea.setSelectionRange(
          Math.min(anchor, position),
          Math.max(anchor, position),
          position < anchor ? "backward" : "forward",
        );
      } else {
        textarea.setSelectionRange(position, position);
      }
    };
    const kill = (target: number) => {
      const from = start === end ? Math.min(head, target) : start;
      const to = start === end ? Math.max(head, target) : end;
      if (from === to) return;
      const text = value.slice(from, to);
      const continues = previousKill?.value === value && previousKill.position === head;
      if (!continues) killed = text;
      else killed = target < head ? text + killed : killed + text;
      replaceRange(textarea, from, to, "");
      afterKill = { value: textarea.value, position: from };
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
        moveLine(textarea, head, action === "previousLine" ? -1 : 1, extend, move);
        break;
      case "documentStart":
        move(0);
        break;
      case "documentEnd":
        move(value.length);
        break;
      case "backspace":
        replaceRange(textarea, start === end ? characterPosition(value, head, -1) : start, end, "");
        break;
      case "delete":
        replaceRange(textarea, start, start === end ? characterPosition(value, head, 1) : end, "");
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
        if (killed) replaceRange(textarea, start, end, killed);
        break;
      case "newline":
        replaceRange(textarea, start, end, "\n");
        break;
      case "openLine":
        replaceRange(textarea, start, end, "\n");
        textarea.setSelectionRange(start, start);
        break;
      case "transpose": {
        if (start !== end) break;
        const middle = head === lineEnd ? characterPosition(value, head, -1) : head;
        if (middle <= lineStart || head === lineStart) break;
        const from = characterPosition(value, middle, -1);
        const to = characterPosition(value, middle, 1);
        replaceRange(textarea, from, to, value.slice(middle, to) + value.slice(from, middle));
        break;
      }
    }
    revealCaret(textarea);
    // Claim even a no-op so an app or browser shortcut cannot run.
    event.preventDefault();
    event.stopPropagation();
    return true;
  };
}
