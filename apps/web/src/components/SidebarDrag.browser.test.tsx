/* oxlint-disable t3code/no-mock-soup-in-tests -- [unmbp] fork tests predate this rule; port them to Story.make or real layers when they change. */
import { createMemoryHistory } from "@tanstack/react-router";
import { DEFAULT_CLIENT_SETTINGS } from "@t3tools/contracts/settings";
import type * as Context from "effect/Context";
import { expect, it, vi } from "vite-plus/test";
import { page } from "vite-plus/test/browser";

import "~/index.css";

import { AppRoot } from "../AppRoot";
import { __setClientSettingsForTests, updateClientSettings } from "../hooks/useSettings";
import { getRouter } from "../router";
import {
  ENVIRONMENT_ID,
  installFakeEnvironment,
  rejectPendingCommand,
  dispatchedCommands,
  threadWithHistory,
  type FakeDriver,
} from "../../test/fakeEnvironment";
import { act, render } from "../../test/render";

vi.mock("../../../../packages/client-runtime/src/connection/driver.ts", async (original) => {
  const [actual, { fakeDriver }, Layer] = await Promise.all([
    original<{ readonly ConnectionDriver: Context.Key<unknown, FakeDriver> }>(),
    import("../../test/fakeEnvironment"),
    import("effect/Layer"),
  ]);
  return { ...actual, layer: Layer.succeed(actual.ConnectionDriver, fakeDriver) };
});

it.each([false, true])(
  "reorders across sidebar renders with Working grouping %s",
  async (working) => {
    const thread = threadWithHistory("sidebar-drag", 1);
    using _environment = installFakeEnvironment([thread, threadWithHistory("z-other-thread", 1)]);
    __setClientSettingsForTests({
      ...DEFAULT_CLIENT_SETTINGS,
      onboardingCompletedAt: "2026-01-01T00:00:00.000Z",
      sidebarWorkingShelfEnabled: working,
      confirmThreadArchive: true,
    });
    await page.viewport(1400, 900);
    const router = getRouter(
      createMemoryHistory({ initialEntries: [`/${ENVIRONMENT_ID}/${thread.id}`] }),
    );
    await router.load();
    const container = document.createElement("div");
    container.style.cssText = "height: 900px; width: 1400px;";
    await using screen = await render(<AppRoot router={router} />, {
      container,
      // AppRoot supplies its own router.
      router: false,
    });
    const item = screen.getByRole("button", { name: /^Thread sidebar-drag/ });
    await expect.element(item).toBeVisible();
    const row = item.element().closest("li");
    if (row === null) throw new Error("Sidebar thread has no list row");
    const bounds = row.getBoundingClientRect();
    const other = screen.getByRole("button", { name: /^Thread z-other-thread/ });
    const otherBounds = other.element().getBoundingClientRect();
    const distance = otherBounds.top + otherBounds.height / 2 - (bounds.top + bounds.height / 2);
    const pointer = (type: string, offset: number, buttons: number) =>
      new PointerEvent(type, {
        bubbles: true,
        cancelable: true,
        pointerId: 1,
        isPrimary: true,
        button: 0,
        buttons,
        clientX: bounds.left + bounds.width / 2,
        clientY: bounds.top + bounds.height / 2 + offset,
      });

    await act(() => row.dispatchEvent(pointer("pointerdown", 0, 1)));
    await act(() => updateClientSettings({ confirmThreadArchive: false }));
    await act(() => document.dispatchEvent(pointer("pointermove", distance, 1)));
    await expect.element(page.elementLocator(row)).toHaveClass("z-20");

    await act(() => updateClientSettings({ confirmThreadArchive: true }));
    await act(() => document.dispatchEvent(pointer("pointermove", distance + 2, 1)));
    await expect.element(page.elementLocator(row)).toHaveClass("z-20");

    await act(() => document.dispatchEvent(pointer("pointerup", distance + 2, 0)));
    await expect.element(page.elementLocator(row)).not.toHaveClass("z-20");
    const firstRow = screen.getByRole("button", { name: /^Thread (sidebar-drag|z-other-thread)/ });
    await expect.element(firstRow.first()).toHaveAccessibleName(/Thread z-other-thread/);

    // The fake never answers commands, and the next case reuses this app's shell. The open
    // thread's visit holds the reorder behind it, so reject both to drop the optimistic order.
    await act(() => rejectPendingCommand("Visit rejected"));
    await vi.waitFor(() => expect(dispatchedCommands().at(-1)?.type).toBe("thread.active.reorder"));
    await act(() => rejectPendingCommand("Reorder rejected"));
    await expect.element(firstRow.first()).toHaveAccessibleName(/Thread sidebar-drag/);
  },
);
