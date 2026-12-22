import { compileResolvedKeybindingsConfig } from "@t3tools/shared/keybindings";
import { useState } from "react";
import { describe, expect, it, vi } from "vite-plus/test";
import { userEvent } from "vite-plus/test/browser";

import { render } from "../../test/render";
import { Input } from "../components/ui/input";
import { resolveShortcutCommand } from "../keybindings";
import { installTextFieldEmacsEditing } from "./textFieldEmacs";

const keybindings = compileResolvedKeybindingsConfig([
  { key: "ctrl+k", command: "commandPalette.toggle" },
  { key: "ctrl+n", command: "chat.new" },
]);

function Fields({ onBlur }: { onBlur?: () => void }) {
  const [value, setValue] = useState("one two three");
  return (
    <>
      <Input
        aria-label="Search"
        style={{ width: 80 }}
        value={value}
        onChange={(event) => setValue(event.target.value)}
        onBlur={onBlur}
      />
      <Input aria-label="Password" type="password" defaultValue="hunter two" />
      <output>{value}</output>
    </>
  );
}

const ctrl = (key: string, target: EventTarget) => ({
  key,
  ctrlKey: true,
  altKey: false,
  metaKey: false,
  shiftKey: false,
  target,
});

describe("Emacs editing in text fields", () => {
  it("edits a controlled search field without blurring it", async () => {
    const onBlur = vi.fn();
    await using screen = await render(<Fields onBlur={onBlur} />);
    using listeners = new DisposableStack();
    listeners.defer(installTextFieldEmacsEditing(window, () => true));
    const input = screen.getByLabelText("Search").element() as HTMLInputElement;
    await userEvent.click(input);

    await userEvent.keyboard("{Control>}e{/Control}");
    expect(input.selectionStart).toBe(13);
    expect(input.scrollLeft).toBeGreaterThan(0);
    await userEvent.keyboard("{Control>}a{/Control}{Control>}f{/Control}{Alt>}f{/Alt}");
    expect([input.selectionStart, input.selectionEnd]).toEqual([3, 3]);
    expect(input.scrollLeft).toBe(0);
    await userEvent.keyboard("{Control>}k{/Control}{Control>}a{/Control}{Control>}y{/Control}");
    await expect.element(screen.getByRole("status")).toHaveTextContent("two threeone");
    expect(document.activeElement).toBe(input);
    expect(onBlur).not.toHaveBeenCalled();
  });

  it("does not let killed password text be yanked elsewhere", async () => {
    await using screen = await render(<Fields />);
    using listeners = new DisposableStack();
    listeners.defer(installTextFieldEmacsEditing(window, () => true));
    const password = screen.getByLabelText("Password").element() as HTMLInputElement;
    await userEvent.click(password);
    await userEvent.keyboard("{Control>}e{/Control}{Control>}u{/Control}");
    expect(password.value).toBe("");
    await userEvent.click(screen.getByLabelText("Search"));
    await userEvent.keyboard("{Control>}y{/Control}");
    await expect.element(screen.getByRole("status")).toHaveTextContent("one two three");
  });

  it("outranks app shortcuts only while enabled, leaving list keys and capture fields alone", async () => {
    await using screen = await render(<Fields />);
    using listeners = new DisposableStack();
    let enabled = true;
    listeners.defer(installTextFieldEmacsEditing(window, () => enabled));
    const input = screen.getByLabelText("Search").element();
    const command = (key: string) =>
      resolveShortcutCommand(ctrl(key, input), keybindings, { platform: "Linux" });
    expect(command("k")).toBeNull();
    expect(command("n")).toBe("chat.new");
    input.setAttribute("data-keybinding-capture", "");
    expect(command("k")).toBe("commandPalette.toggle");
    input.removeAttribute("data-keybinding-capture");
    enabled = false;
    expect(command("k")).toBe("commandPalette.toggle");
  });
});
