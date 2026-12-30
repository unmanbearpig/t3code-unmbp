# Keybindings

Customize keyboard shortcuts in **Settings → Keybindings** on web and desktop. That page lists every available command ID and default binding.

To free a default shortcut, choose **Unassign** from its row menu (**Reset to default** restores it).

## Leader shortcuts

Press and release **Ctrl+.**, then press **N** for the next thread, **P** for the
previous thread, or **1–9** to jump to a displayed thread. The numbers choose
results in the command palette and models in the model picker. **B** toggles the
sidebar, **J** toggles the terminal, **K** opens commands, **M** opens the model
picker, **C** starts a thread in the current project, and **Shift+N** opens the
new-thread project chooser when there is more than one project.

Change or disable the trigger in **Settings → Keybindings → Leader key**. The
trigger belongs to this device. Leader shortcuts work throughout web and desktop,
including Settings, the composer, terminals, and the embedded browser. Escape,
two seconds without a successor, or losing focus cancels the sequence. An unbound
successor keeps its normal behavior. Keys use your keyboard layout.

Use `leader+n`, `leader+1`, or `leader+shift+n` in a binding. When recording a
shortcut in Settings, press the trigger followed by the successor. Additional
modifiers apply to the successor; release Ctrl before pressing a plain leader key.
On mobile, set the trigger in **Settings → Keyboard**; hardware keyboards support
leader bindings for the available native navigation commands.

> Note: `mod` means `Cmd` on macOS and `Ctrl` on Windows and Linux.

## Common composer shortcuts

| Action                      | Default         | Notes                                                                                                                                    |
| --------------------------- | --------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| Start / finish dictation    | `mod+shift+d`   | `Esc` discards. See [Voice input](./voice-input.md).                                                                                     |
| Opposite queue/steer action | `mod+Enter`     | Uses the non-default follow-up behavior while a turn runs.                                                                               |
| Start thread in background  | `mod+Alt+Enter` | Also `mod+Enter` in a new thread; opens a fresh draft immediately.                                                                       |
| Send and go to next thread  | `mod+Enter`     | In an idle thread; stays for a draft begun during a turn, queued messages, or background work. Add `Shift` if sending needs `mod+Enter`. |
| Send first queued message   | `Ctrl+Enter`    | Empty or unfocused composer on Windows/Linux, or once stopped; `mod+Shift+Enter` also works while typing. Steers, or starts a turn.      |
| Pick model                  | `mod+shift+m`   | `mod+shift+up/down` switches providers inside the picker.                                                                                |
| Pick host / environment     | `mod+shift+h`   | Bind **Composer: Cycle Host** to step without a menu.                                                                                    |
| Pick effort                 | `mod+shift+e`   | Use `ctrl+shift+,` to decrease effort or `ctrl+shift+.` to increase it without opening the picker. Use Control on Mac too.               |
| Pick permissions            | `mod+shift+a`   |                                                                                                                                          |
| Pick workspace mode         | `mod+shift+x`   | `mod+shift+l` reuses the previous worktree directly.                                                                                     |
| Pick Git branch             | `mod+shift+g`   |                                                                                                                                          |

Configure whether `Enter` sends or requires `mod+Enter` in **Settings → Chat → Send shortcut** (`Shift+Enter` always inserts a newline).

In the model picker, use `Up`/`Down`/`Enter` to select a model. `Right` moves into the highlighted model's effort levels, where `Enter` picks the model at that level. `Left`/`Tab` moves to the provider tabs, and `Down` returns to search.

## Copy pull request and thread references

- `mod+shift+c`: Copies the open PR's URL (or copies a thread chip link when no PR is open).
- `mod+shift+k`: Copies the open PR's `#number`.

Remap under **Copy Link or Thread** and **Copy Number** in **Settings → Keybindings**.

## Find

- **Current thread** (`chat.find`, default `mod+f` outside terminals/previews): Searches all messages and plans in the thread (requires an up-to-date server). Use `Enter` / `Shift+Enter` to step through matches and `Esc` to close.
- **Diffs** (`mod+f` inside a diff or PR Code tab): Searches all loaded files in the diff, unfolding matching files. Not configurable. Very large uncommitted diffs only search files loaded so far.
- **PDF** (`preview.find`, default `mod+f`): Search the loaded document with the PDF pane focused. Press Esc to close Find.
- **Browser page** (`preview.find`, default `mod+f` in a desktop browser tab): Searches the open page. If a page handles `mod+f` itself, use the browser's **⋮** menu. Not supported in web clients or streamed browser tabs.

## Hardware keyboards on iPad and Android

- **iPad**: `Cmd+1`–`Cmd+9` open the first nine visible threads. Hold `Cmd` to see each thread's number; the numbers stay put until you let go, even if new activity reorders the list. `Cmd+K` opens the command palette (prefix with `>` for actions only); `Cmd+Shift+H` cycles host on a new thread. `Cmd+Option+O` opens **Arrange threads**. `Return` sends (`Shift+Return` for newline; `Cmd+Return` for opposite follow-up). Change Return behavior in **Settings → Keyboard**.
- **Android**: `Ctrl+1`–`Ctrl+9` open threads the same way, and holding `Ctrl` shows their numbers. `Ctrl+Alt+O` opens **Arrange threads**. Same composer Return behavior using `Ctrl` instead of `Cmd`. The on-screen keyboard's Return always inserts a newline.

A fresh Ctrl+D in an empty composer settles the thread and opens the next thread
you can act on, skipping Working and Waiting threads. Holding the key does not
settle more threads. Ctrl+D inside a terminal keeps its terminal behavior.

## Emacs / readline editing

Ctrl+J inserts a newline in the web and desktop composer and other multiline
text boxes, even when Emacs / readline editing is off.

Enable **Settings → General → Emacs / readline editing** to use these keys in
the web and desktop message composer, in both rich text and plain Markdown modes,
and in the app's other text boxes, such as search fields, dialogs, and comments.
In single-line fields, Ctrl+N, Ctrl+P, Ctrl+J, Ctrl+O, and Alt+Up / Alt+Down keep
their usual behavior. The focused text box takes priority over conflicting app shortcuts.
Turn the setting off to restore the default behavior. Super/Command is unchanged.
Ctrl+D deletes the selected text or the following character. At the end of a
nonempty prompt it does nothing. In an empty prompt it settles the thread and
opens the next thread you can act on. Use `ctrl+d` for Control on every platform.

| Keys                                                        | Action                                                            |
| ----------------------------------------------------------- | ----------------------------------------------------------------- |
| Ctrl+A / Ctrl+E                                             | Beginning / end of the hard line                                  |
| Ctrl+B / Ctrl+F                                             | Previous / next character                                         |
| Ctrl+P / Ctrl+N                                             | Previous / next visual line, or suggestion while its menu is open |
| Alt+B / Alt+F, Alt+Left / Alt+Right, Ctrl+Left / Ctrl+Right | Previous / next word                                              |
| Alt+Up / Alt+Down                                           | Beginning / end of the hard line                                  |
| Alt+< / Alt+>                                               | Beginning / end of the prompt                                     |
| Ctrl+H / Ctrl+D                                             | Delete the preceding / following character                        |
| Ctrl+K / Ctrl+U                                             | Kill to the end / beginning of the hard line                      |
| Ctrl+W, Alt+Backspace, Ctrl+Backspace                       | Kill the preceding word                                           |
| Alt+D, Alt+Delete, Ctrl+Delete                              | Kill the following word                                           |
| Ctrl+Y                                                      | Yank the killed text                                              |
| Ctrl+T                                                      | Transpose adjacent characters                                     |
| Ctrl+J / Ctrl+O                                             | Insert a newline / open a line without moving past it             |

Add Shift to movement keys to select text. Alt+< and Alt+> move to prompt
boundaries without extending the selection. Ctrl+K at line end kills the newline.
Consecutive kills combine; yank retains formatting and embedded references.
The composer has its own kill buffer; other text boxes share one, and text killed in
a password field is not kept.
The kill buffer belongs to the mounted composer, so switching threads or toggling
rich text can clear it. Terminal key handling is unchanged.

## Edit the configuration file

Keybindings are stored on the environment's machine at `~/.t3/userdata/keybindings.json` as a JSON array:

```json
[
  { "key": "mod+g", "command": "terminal.toggle" },
  { "key": "mod+shift+g", "command": "terminal.new", "when": "terminalFocus" }
]
```

New default bindings are added on startup without overwriting customized commands. Invalid rules are ignored and listed at the top of **Settings → Keybindings**, where you can see what is wrong and remove them. An unparseable file falls back to defaults.

### Rule shape and key syntax

Each rule requires `key` and `command`, plus an optional `when` condition. Project scripts use `script.{id}.run` (e.g. `script.test.run`).

Join modifiers and keys with `+` (`mod`, `cmd`/`meta`, `ctrl`/`control`, `alt`/`option`, `shift`, `leader`). `leader` starts a two-stroke sequence using this device’s configured trigger.

### When conditions

Available context keys: `terminalFocus`, `terminalOpen`, `previewFocus`, `previewOpen`, `rightPanelOpen`, `modelPickerOpen`, `usagePageOpen`, `composerFocus`, `draftThreadRoute`, `turnRunning`, `composerEmpty`, `editableFocus`, `isMac`, `isWeb`, `isDesktop`, `externalTerminalAvailable` (desktop can open the current project in a terminal, on this computer or over SSH). Unknown keys evaluate to `false`.

Combine with `!`, `&&`, `||`, and parentheses:

```json
{ "key": "mod+j", "command": "terminal.toggle", "when": "terminalOpen && !terminalFocus" }
```

> Tip: `mod+1`–`mod+9` default to `isDesktop` so they don't hijack browser tabs. Remove that condition in Settings if you want thread jumps on web.

## Precedence

The last matching rule in `keybindings.json` wins, even across different commands. Place more specific rules after general ones.

## Commands with special behavior

- `thread.stop` (`Escape`): Interrupts the running turn when no dialog, menu, Find bar, or text input (except an empty composer) has focus. While the usage limits panel is open, Escape closes it first, even with text in the composer.
- `thread.popout` (desktop only) opens the thread in its own window or returns it to the main window. Enable **Settings → Labs → Thread pop-out windows** and assign a shortcut to use it.
- `thread.regenerateTitle`: Regenerates the focused thread's title (unbound by default).
- `thread.previousTurn` / `thread.nextTurn` (unbound by default): Jumps to the previous or next prompt in the open thread, like the minimap arrows.
- `thread.toggleRead` (unbound by default): Marks the focused thread's latest result read or unread.
- `chat.citeSelection`: Cites the text selected in an assistant message, like clicking **Cite** (unbound by default).
- `thread.undo` (`mod+z`): Undoes recent sidebar actions (unpin, settle, snooze, archive, discard draft) within 5 seconds, including consecutive actions of the same kind.
- `navigation.back` (`mod+[`) / `navigation.forward` (`mod+]`): Moves through visited pages.
- On desktop, `Ctrl+Tab` (`thread.next`) and `Ctrl+Shift+Tab` (`thread.previous`) cycle through the sidebar in the same order as `mod+1` through `mod+9`. Browsers reserve these shortcuts for tabs.
- To switch by visit history, assign shortcuts to `thread.recent.next` and `thread.recent.previous` in **Settings → Keybindings**. With a Ctrl shortcut, hold Ctrl to see the list, press Tab to move, then release Ctrl to open the selected thread. Press Escape to cancel.
- `chat.new` / `chat.newLocal` / `chat.newWithoutProject` (`mod+alt+n`): Start new threads using your [new-thread defaults](./thread-sidebar.md#start-a-thread) or [without a project](./thread-sidebar.md#start-without-a-project).

## Reserved and platform shortcuts

- `Ctrl+Shift+N` (desktop) opens your selected external terminal (foot, kitty, Alacritty, nsst, st, or xterm, chosen in **Settings → General → External terminal**; if it cannot run here, another installed one opens) in its own window, in the thread's worktree when one is selected. Environments on other computers open over [mosh](https://mosh.org) when it is installed on both computers, otherwise over SSH; both need your SSH key there. If mosh cannot connect because its UDP ports are blocked, press `Ctrl+^` then `.` to continue over SSH. The **Open in** menu in thread details remembers your choice. **Terminal** opens a shell. **Vim** and **Neovim** open the project directory in that terminal using the editor installed on the project machine. Web and mobile clients cannot open it. Rebind under **Terminal: Open External Window**.
- `mod+w` (desktop) closes the focused terminal, the selected range of right-panel tabs, or the active tab if there is no range. On web, browsers intercept `mod+w`. Rebind `rightPanel.close` and `terminal.close` to a shortcut such as `alt+w`.
- `mod+shift+t`: Reopens the last closed panel tab (files, diffs, PRs, browsers, devices) in order. Browser tabs reopen as fresh sessions. Rebind on web if your browser intercepts it.
- Keep `!terminalFocus` when remapping shortcuts that shouldn't intercept terminal input. `sidebar.toggle` ignores `Ctrl+B` inside terminals so `tmux` keeps its prefix (`Cmd+B` still works on macOS).

## Desktop quit shortcut

`Cmd+Q` (macOS) or `Ctrl+Q` (Windows/Linux) defaults to **Hold** mode: hold for 1.2 seconds or press twice within 500 ms. Change this in **Settings → General → Confirmations → Quit shortcut** to **Direct** or **Double press**. Quitting from the application menu always exits immediately.
