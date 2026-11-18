# Keybindings

Customize shortcuts in **Settings → Keybindings** on web and desktop. That page
also lists the command IDs and defaults available in your version.

To free a default shortcut for another command, choose **Unassign** from its row's
actions menu. **Reset to default** brings it back.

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

## Composer controls

`mod+shift+d` starts dictation in the focused editor, or the composer, and finishes it on the next press;
`Esc` discards the recording. Change the chord under **Composer: Start or Finish
Dictation**, and the hold or toggle behavior in **Settings → Voice**. See
[Voice input](./voice-input.md).

In **Settings → Chat → Send shortcut**, choose whether Enter sends, requires
`mod+Enter` for multiline prompts, or always requires `mod+Enter`. `Shift+Enter`
inserts a new line. This applies to the web and desktop composer at desktop widths.

**Follow-up behavior** chooses Queue or Steer while the agent runs. Use
`mod+Enter` to do the opposite for one message, even when the send shortcut
requires a modifier. `mod+Alt+Enter` sends, keeps that thread running in the
background, and opens a fresh new-thread composer. In a new thread, `mod+Enter`
does the same. Change these shortcuts in **Settings → Keybindings** under
**Composer: Opposite Queue or Steer Action**, **Composer: Start in Background**,
or **Composer: Send and Start New Thread**. These bindings take priority over the
send shortcut. Click the send button to use the configured follow-up behavior.

When a thread has queued messages, `mod+Shift+Enter` sends the first one as a steer
while a turn is running, or as a new turn when the thread is stopped. Change it under
**Queue: Send First Queued Message** in Keybindings.

Use `mod+shift+m` to choose a model and `mod+shift+h` to choose a host.
To step a new thread to the next machine instead of opening the menu, bind
**Composer: Cycle Host** in Keybindings. It has no default shortcut.
Use `mod+shift+e` for effort, `mod+shift+a` for permissions, `mod+shift+x` for the
workspace, and `mod+shift+g` for the Git branch. The workspace menu includes the
current checkout, a new worktree, and the previous worktree when available.
Use `mod+shift+l` to reuse the previous worktree directly.

To change effort one step without opening the picker, bind
**Composer: Increase Effort** and **Composer: Decrease Effort** in Keybindings.
Both are unbound by default. Increase wraps from the highest level to the
lowest, and decrease wraps from the lowest level to the highest.

In the model picker, press Left in an empty search field or Shift+Tab to reach
the provider list. Use Up/Down to move and Enter to choose. Right returns to
model search. Right at the end of the search moves to the highlighted model's effort
levels, and Left comes back. Choosing a model keeps the picker open on its effort. `mod+shift+up` and `mod+shift+down` switch providers directly and clear the
search. These provider shortcuts can also be changed in Settings.

These shortcuts run inside the focused web or desktop client. `mod` uses Command
on macOS and Ctrl on Windows and Linux, including GNOME, KDE Plasma, Niri, and
Hyprland. If a custom desktop shortcut takes the same keys, choose another binding
in Settings.

## Copy pull request references

With a PR open in the right panel or on the Pull requests page, use `mod+shift+c`
to copy its URL and `mod+shift+k` to copy its number with a `#` prefix.
Both shortcuts can be changed in Settings. Search for “Copy Link or Thread”
or “Copy Number”. They copy the selected PR and leave terminal input alone.
Without a PR, `mod+shift+c` copies the thread itself, which pastes into a
composer as a thread chip.

## Find in a diff

Click into a diff in the Diff panel or a pull request's Code tab, then press
`mod+f` to search every file in it, including folded files and unchanged lines
hidden between changes. Enter and `Shift+Enter` move between matches, and a
match in a folded file opens it. Escape closes the search. This shortcut is not
configurable. A very large uncommitted diff loads its files as you scroll, and
find only searches the files loaded so far.

## iPad

With a hardware keyboard, use `Cmd+1` through `Cmd+9` to open the first nine
displayed threads. The shortcuts follow the current list filters and order.
`Cmd+K` opens the command palette to search commands, projects, and threads.
Use the arrow keys and Return to choose a result, or `Cmd+1` through `Cmd+9` to
choose directly. Escape or `Cmd+K` closes the palette. Start a search with `>`
to show only actions.

In a new thread, `Cmd+Shift+H` moves the draft to the next machine.

In the composer, Return sends and `Shift+Return` inserts a new line. While a
turn is running, `Cmd+Return` sends with the other follow-up action. To make
Return insert a new line instead, change the Return key behavior in Settings →
Keyboard; `Cmd+Return` then sends.

## Android

With a hardware keyboard, the composer handles Return as on iPad, with `Ctrl` in
place of `Cmd`. The on-screen keyboard's Return always inserts a new line.

A fresh Ctrl+D in an empty composer settles the thread and opens the next thread
you can act on, skipping Working and Waiting threads. Holding the key does not
settle more threads. Ctrl+D inside a terminal keeps its terminal behavior.

## Emacs / readline editing

Ctrl+J inserts a newline in the web and desktop composer and other multiline
text boxes, even when Emacs / readline editing is off.

Enable **Settings → General → Emacs / readline editing** to use these keys in
the web and desktop message composer, in both rich text and plain Markdown modes.
The composer takes priority over conflicting app shortcuts while it has focus.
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
The kill buffer belongs to the mounted composer, so switching threads or toggling
rich text can clear it. Terminal key handling is unchanged.

## Edit the configuration file

Keybindings live on the environment's machine, in
`~/.t3/userdata/keybindings.json` by default. You can edit this file directly.
It is a JSON array of rules:

```json
[
  { "key": "mod+g", "command": "terminal.toggle" },
  { "key": "mod+shift+g", "command": "terminal.new", "when": "terminalFocus" }
]
```

T3 Code creates the file with its defaults and adds new defaults on later startups.
New defaults do not replace commands you customized. If a new default overlaps one
of your shortcuts, [rule order](#precedence) decides which runs.
Invalid rules are ignored; if the file cannot be parsed, T3 Code uses defaults.

## Rule shape

Each rule requires a `key` shortcut and a `command` ID. An optional `when`
expression restricts when it runs.

Project scripts use `script.{id}.run`, such as `script.test.run`.

## Key syntax

Join modifiers and a key with `+`, such as `mod+shift+d` or `ctrl+l`.
`mod` means Command on macOS and Control elsewhere. Other modifiers are
`cmd` / `meta`, `ctrl` / `control`, `alt` / `option`, `shift`, and `leader`.
`leader` starts a two-stroke sequence using this device’s configured trigger.

## When conditions

Available context keys are `terminalFocus`, `terminalOpen`, `previewFocus`,
`previewOpen`, `rightPanelOpen`, `modelPickerOpen`, `usagePageOpen`, `composerFocus`,
`draftThreadRoute`, `turnRunning`, `composerEmpty`, `editableFocus`, `isWeb`, and `isDesktop`.
In a thread, `rightPanelOpen` is true while its right panel is open; the default
`mod+t` uses it to open the panel's new-tab menu.
`draftThreadRoute` is true on a draft thread, including a restored draft, until it is first sent.
`composerEmpty` is true while the composer has no text, attachments, or context, and is not
editing a queued message or answering a question.
`editableFocus` is true while a text field, the composer, or another editor has
the keyboard. `isWeb` is true in a browser tab. `isDesktop` is true in the
desktop app. Unknown keys evaluate to `false`.

`mod+1` through `mod+9` jump to the first nine threads, and to models while the
model picker is open. The thread jumps do not run while the model picker is open.
Those defaults use `isDesktop` so they do not steal the
browser's tab-switch shortcuts. Remove that condition in Settings if you want
the same jumps in a browser.

Combine keys with `!` for not, `&&` for and, `||` for or, and parentheses:

```json
{ "key": "mod+j", "command": "terminal.toggle", "when": "terminalOpen && !terminalFocus" }
```

## Find in the current thread

`chat.find` searches conversation messages and proposed plans in the active thread. Entering a
query searches the entire thread, including older messages. Thread search requires server support;
update an older server to enable it. Select **Retry** if a search fails. It defaults to
`mod+f` outside terminals and previews. Press **Enter** or **Shift+Enter** to move between matches,
and **Escape** to close find.

## Find on a browser page

`preview.find` (`mod+f` while a browser has focus) searches the open page in the desktop app. It
is also in the browser's **⋮** menu and the command palette. A page that handles `mod+f` itself,
such as a code editor, keeps its own find. Use the **⋮** menu to reach the browser's find there.
Streamed browser tabs and T3 Code in a web browser do not support it.

## Precedence

The last rule whose key and condition both match wins, even if it belongs to a
different command. Put a more specific rule after a general one when they share
a shortcut.

## Commands with special behavior

`thread.stop` interrupts the running turn in the focused thread. It has no default
shortcut; assign one in **Settings → Keybindings**.

`thread.regenerateTitle` generates a new title for the focused thread, like
**Regenerate title** in the thread menu. It has no default shortcut.

`thread.undo` (`mod+z` by default) reverses the actions shown in the notice at the
bottom of the sidebar, such as unpin, settle, snooze, archive, or discarding a
draft. Consecutive
actions of the same kind undo together. The notice remains available for five
seconds after the latest action. Right after an action, the shortcut works even
in a text field such as the composer. Once you type or press another key, the
field gets its own undo back. Terminals always keep their native shortcut.

`navigation.back` (`mod+[` by default) and `navigation.forward` (`mod+]`) move
through the pages you have visited, like a browser's back and forward buttons.

`chat.new` may ask you to choose a project when there is more than one.
`chat.newLocal` (`leader+c`) skips that chooser. Both use your
[new-thread defaults](./thread-sidebar.md#start-a-thread). `chat.newWithoutProject`
(`mod+alt+n`) starts a thread [without a project](./thread-sidebar.md#start-without-a-project).

## Reserved shortcuts

In the desktop app, `Ctrl+Shift+N` opens your selected external terminal in its own
window for a project on the same computer. It uses the thread's worktree when one
is selected. Connections through LAN, Tailscale, or T3 Connect also work when the
environment runs on this computer. Choose foot, kitty,
or Alacritty in **Settings → General → External terminal** and change the shortcut
under **Terminal: Open External Window** in Keybindings. Install the terminal on
the desktop app's computer first. The shortcut does nothing for environments on
other computers or in the web and mobile clients.

The `externalTerminalAvailable` condition is true when the desktop app has verified
that the current project's environment runs on this computer.

In the desktop app, `mod+w` closes the focused terminal or the active right-panel
tab. When nothing remains to close, it does nothing; it never closes the window. In a browser, `mod+w`
closes the browser tab; rebind `rightPanel.close` and `terminal.close` to an available
shortcut such as `alt+w`.

`mod+shift+t` reopens the last closed tab across the app, including files,
diffs, pull requests, browsers, and devices, in the order you closed them.
A browser opens in a fresh session without its old page history. Incognito tabs
can reopen until you reload or quit the app. This shortcut does not undo deleted work.
Browsers also use it to reopen browser tabs; choose another binding in Settings
if the browser takes it first.

Many defaults include `!terminalFocus` so they do not intercept terminal input.
Keep that condition when remapping them if you want the same behavior.
`sidebar.toggle` never takes a Ctrl chord from a focused terminal, so tmux's `Ctrl+B`
prefix reaches it. On macOS, `Cmd+B` still toggles the sidebar there.

## Desktop quit shortcut

Use `Cmd+Q` on macOS or `Ctrl+Q` on Windows and Linux. In the default **Hold** mode,
hold for 1.2 seconds or press twice within 500 milliseconds. Holding requires
keyboard repeat; if repeat is disabled, use two presses or the application menu.

Change **Settings → General → Confirmations → Quit shortcut** to **Direct** for a
single press or **Double press** for two presses only. Choosing **Quit** from the
application menu always quits immediately.
