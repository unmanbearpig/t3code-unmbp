import { describe, expect, it } from "vite-plus/test";

import { mobileLeaderCommand } from "./hardwareKeyboardCommands";

describe("mobile leader commands", () => {
  it("maps app commands to native actions and leaves unavailable commands out", () => {
    expect(mobileLeaderCommand("thread.next")).toBe("thread.next");
    expect(mobileLeaderCommand("thread.jump.1")).toBe("thread.jump.1");
    expect(mobileLeaderCommand("terminal.toggle")).toBe("terminal");
    expect(mobileLeaderCommand("commandPalette.toggle")).toBe("commandPalette");
    expect(mobileLeaderCommand("modelPicker.toggle")).toBeNull();
  });
});
