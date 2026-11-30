// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

// DOM tier: the ui component set (src/components/ui) on the dev-only gallery
// page (ui-gallery.html). No daemon: every check is roles, names, keyboard
// and aria state.

import { expect, test, type Page } from "@playwright/test";

async function gallery(page: Page): Promise<void> {
  await page.goto("/ui-gallery.html");
  await expect(page.getByRole("heading", { name: "ui gallery" })).toBeVisible();
}

const log = (page: Page) => page.getByTestId("log");

test.beforeEach(async ({ page }) => {
  await gallery(page);
});

test("Theme: data-theme switches between dark and light", async ({ page }) => {
  const html = page.locator("html");
  await expect(html).toHaveAttribute("data-theme", "dark");
  await page.getByTestId("theme-switch").getByRole("radio", { name: "Light" }).click();
  await expect(html).toHaveAttribute("data-theme", "light");
});

test("Button: variants click; busy ignores clicks; disabled is disabled", async ({ page }) => {
  const s = page.getByTestId("g-button");
  await s.getByRole("button", { name: "Create" }).click();
  await expect(log(page)).toHaveText("primary");
  const busy = s.getByRole("button", { name: "Saving" });
  await expect(busy).toHaveAttribute("aria-busy", "true");
  await busy.click({ force: true });
  await expect(log(page)).toHaveText("primary");
  await expect(s.getByRole("button", { name: "Disabled" })).toBeDisabled();
});

test("IconButton: named by its label; pressed state", async ({ page }) => {
  const s = page.getByTestId("g-iconbutton");
  await s.getByRole("button", { name: "Copy" }).click();
  await expect(log(page)).toHaveText("icon");
  await expect(s.getByRole("button", { name: "Pinned" })).toHaveAttribute("aria-pressed", "true");
});

test("Field + TextInput: label, hint, required and the error wiring", async ({ page }) => {
  const input = page.getByRole("textbox", { name: /Name/ });
  await expect(input).toHaveAttribute("required", "");
  await expect(input).toHaveAccessibleDescription(/Lowercase letters/);
  await input.fill("bad");
  await expect(input).toHaveAttribute("aria-invalid", "true");
  await expect(page.getByTestId("g-field").getByRole("alert")).toHaveText("Name must not be bad");
  await input.fill("good");
  await expect(input).not.toHaveAttribute("aria-invalid", "true");
});

test("Select: labelled native select", async ({ page }) => {
  const select = page.getByRole("combobox", { name: "Region" });
  await select.selectOption("eu");
  await expect(select).toHaveValue("eu");
});

test("Toggle: a switch that flips by click and Space", async ({ page }) => {
  const sw = page.getByRole("switch", { name: "Audited" });
  await expect(sw).toHaveAttribute("aria-checked", "false");
  await sw.click();
  await expect(sw).toHaveAttribute("aria-checked", "true");
  await sw.press("Space");
  await expect(sw).toHaveAttribute("aria-checked", "false");
});

test("SegmentedControl: radiogroup with arrow keys skipping disabled", async ({ page }) => {
  const group = page.getByRole("radiogroup", { name: "Mode" });
  const raft = group.getByRole("radio", { name: "Raft" });
  await expect(raft).toHaveAttribute("aria-checked", "true");
  await raft.focus();
  await page.keyboard.press("ArrowRight");
  const embedded = group.getByRole("radio", { name: "Embedded" });
  await expect(embedded).toHaveAttribute("aria-checked", "true");
  await expect(embedded).toBeFocused();
  await page.keyboard.press("Home");
  await expect(group.getByRole("radio", { name: "Standalone" })).toHaveAttribute(
    "aria-checked",
    "true",
  );
});

test("Tabs: tablist with arrows and a linked panel", async ({ page }) => {
  const list = page.getByRole("tablist", { name: "Database tools" });
  const keys = list.getByRole("tab", { name: /Keys/ });
  await expect(keys).toHaveAttribute("aria-selected", "true");
  await keys.focus();
  await page.keyboard.press("ArrowRight");
  const query = list.getByRole("tab", { name: "Query" });
  await expect(query).toHaveAttribute("aria-selected", "true");
  await expect(page.getByRole("tabpanel", { name: "Query" })).toHaveText("Panel query");
  await page.keyboard.press("End");
  await expect(list.getByRole("tab", { name: "Stats" })).toBeFocused();
});

test("StatusDot: the state is in words, hidden label still named", async ({ page }) => {
  const s = page.getByTestId("g-statusdot");
  await expect(s.getByText("Healthy")).toBeVisible();
  await expect(s.getByText("Down")).toHaveClass(/sr-only/);
});

test("Skeleton: a busy status named Loading", async ({ page }) => {
  const sk = page.getByTestId("g-skeleton").getByRole("status", { name: "Loading" });
  await expect(sk).toHaveAttribute("aria-busy", "true");
});

test("Signet: each seal state named in words; clickable as a button", async ({ page }) => {
  await expect(page.getByRole("img", { name: "Unsealed" })).toHaveAttribute(
    "data-state",
    "unsealed",
  );
  await expect(page.getByRole("img", { name: "Sealed (tenant acme)" })).toBeVisible();
  const ceremony = page.getByTestId("signet-ceremony");
  await expect(ceremony).toHaveAccessibleName("Unseal in progress, 2 of 3 shares received");
  await expect(ceremony.locator('[data-received="true"]')).toHaveCount(2);
  await expect(ceremony.locator("circle")).toHaveCount(3);
  await page.getByRole("button", { name: "Seal state unknown" }).click();
  await expect(log(page)).toHaveText("signet");
});

test("EmptyState: title, description and the one action", async ({ page }) => {
  const s = page.getByTestId("g-emptystate");
  await expect(s.getByRole("heading", { name: "No databases" })).toBeVisible();
  await s.getByRole("button", { name: "Create database" }).click();
  await expect(log(page)).toHaveText("empty-action");
});

test("Menu: menu button keyboard pattern", async ({ page }) => {
  const trigger = page.getByTestId("menu").getByRole("button", { name: "More" });
  await expect(trigger).toHaveAttribute("aria-haspopup", "menu");
  await trigger.focus();
  await page.keyboard.press("ArrowDown");
  await expect(trigger).toHaveAttribute("aria-expanded", "true");
  await expect(page.getByRole("menuitem", { name: "Copy id" })).toBeFocused();
  await page.keyboard.press("ArrowDown");
  await expect(page.getByRole("menuitem", { name: "Delete" })).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("menu")).toHaveCount(0);
  await expect(trigger).toBeFocused();
  await page.keyboard.press("ArrowUp");
  await expect(page.getByRole("menuitem", { name: "Delete" })).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(log(page)).toHaveText("delete");
});

test("Table: sort, filter, paginate and open a row", async ({ page }) => {
  const s = page.getByTestId("g-table");
  const table = s.getByRole("table", { name: "Databases" });
  const keysHeader = table.getByRole("columnheader", { name: "Keys" });
  await expect(keysHeader).toHaveAttribute("aria-sort", "none");
  await keysHeader.getByRole("button").click();
  await expect(keysHeader).toHaveAttribute("aria-sort", "ascending");
  await expect(s.getByTestId("table-row").first()).toHaveAttribute("data-key", "accounts");
  await keysHeader.getByRole("button").click();
  await expect(keysHeader).toHaveAttribute("aria-sort", "descending");
  await expect(s.getByTestId("table-row").first()).toHaveAttribute("data-key", "events");
  await expect(s.getByTestId("table-page")).toHaveText("Page 1 of 2");
  await s.getByRole("button", { name: "Next page" }).click();
  await expect(s.getByTestId("table-row")).toHaveCount(1);
  await s.getByRole("searchbox", { name: "Filter" }).fill("bill");
  await expect(s.getByTestId("table-row")).toHaveCount(1);
  await s.getByTestId("table-row").press("Enter");
  await expect(log(page)).toHaveText("row:billing");
  await s.getByRole("searchbox", { name: "Filter" }).fill("zzz");
  await expect(s.getByTestId("table-empty")).toHaveText("Nothing matches");
});

test("Sheet: focus moves in, Escape closes, focus returns", async ({ page }) => {
  const opener = page.getByTestId("open-sheet");
  await opener.click();
  const sheet = page.getByRole("dialog", { name: "Database orders" });
  await expect(sheet).toBeVisible();
  await expect(sheet).toBeFocused();
  await expect(sheet).toHaveAccessibleDescription("120 keys");
  await page.keyboard.press("Escape");
  await expect(sheet).toHaveCount(0);
  await expect(opener).toBeFocused();
  await opener.click();
  await page.getByTestId("sheet-close").click();
  await expect(page.getByTestId("sheet")).toHaveCount(0);
});

test("ConfirmDialog: modal, focus on Cancel, Escape cancels, confirm runs", async ({ page }) => {
  await page.getByTestId("open-confirm").click();
  const dialog = page.getByRole("dialog", { name: "Delete database" });
  await expect(dialog).toBeVisible();
  await expect(dialog).toHaveAccessibleDescription("Delete database orders and its 120 keys.");
  await expect(dialog.getByRole("button", { name: "Cancel" })).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(dialog).toBeHidden();
  await expect(log(page)).toHaveText("cancelled");
  await page.getByTestId("open-confirm").click();
  await dialog.getByRole("button", { name: "Delete" }).click();
  await expect(log(page)).toHaveText("confirmed");
  await expect(dialog).toBeHidden();
});

test("ConfirmDialog: typed confirmation unlocks the action", async ({ page }) => {
  await page.getByTestId("open-typed").click();
  const dialog = page.getByRole("dialog", { name: "Delete tenant" });
  const confirm = dialog.getByRole("button", { name: "Delete tenant" });
  await expect(confirm).toBeDisabled();
  await dialog.getByTestId("typed-dialog-typed").fill("acm");
  await expect(confirm).toBeDisabled();
  await dialog.getByTestId("typed-dialog-typed").fill("acme");
  await confirm.click();
  await expect(log(page)).toHaveText("tenant-deleted");
});

test("Toast: status for success, alert for error, dismissable", async ({ page }) => {
  await page.getByTestId("toast-ok").click();
  const region = page.getByTestId("toast-region");
  await expect(region.getByRole("status")).toContainText("Unsealed");
  await page.getByTestId("toast-err").click();
  await expect(region.getByRole("alert")).toContainText("share 2 is not valid");
  await region.getByRole("alert").getByRole("button", { name: "Dismiss notification" }).click();
  await expect(region.getByRole("alert")).toHaveCount(0);
});
