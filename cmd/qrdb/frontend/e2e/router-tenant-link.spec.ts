// SPDX-License-Identifier: Apache-2.0

/**
 * router-tenant-link.spec.ts (mocked tier, web mode)
 *
 * A tenant-qualified database deep link (#/t/<tenant>/db/<name>/<tool>)
 * opens the database only when that tenant owns it. Database names repeat
 * across tenants, so a link naming another tenant must not open the
 * caller's same-named database: it stays on Home with an error toast.
 * The router is mode-neutral, so the standalone web mock is enough.
 */

import { webTest as test, expect, defaultWebMockState, type WebMockState } from "./fixtures/web-mode-mock.ts";

const LOAD_TIMEOUT = 10_000;

// Built outside the literal: the mock's database type has no tenant field,
// the list handler returns the entries as they are.
const orders = { name: "orders", backend: "badger", status: "open", tenantId: "acme" };

const acmeOrdersState: WebMockState = {
  ...defaultWebMockState,
  databases: [orders],
};

test.describe("Router - tenant-qualified database links", () => {
  test.use({ webMockState: acmeOrdersState });

  test("a link naming the owning tenant opens the database", async ({ page }) => {
    // The data tool reads the database's keys and revision once it opens.
    await page.route("**/kv/scan**", (route) =>
      route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ kvs: [], more: false }) }),
    );
    await page.route("**/kv/revision**", (route) =>
      route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify({ revision: 1 }) }),
    );
    await page.goto("/#/t/acme/db/orders/data");
    await expect(page.getByTestId("rail").getByRole("button", { name: "orders", exact: true })).toHaveAttribute(
      "aria-current",
      "page",
      { timeout: LOAD_TIMEOUT },
    );
    await expect(page).toHaveURL(/#\/t\/acme\/db\/orders\/data$/);
  });

  test("a link naming another tenant stays on Home with an error", async ({ page }) => {
    await page.goto("/#/t/other/db/orders/data");
    await expect(page.getByText('No database "orders" in tenant "other" on this server')).toBeVisible({
      timeout: LOAD_TIMEOUT,
    });
    await expect(page.getByTestId("rail").getByRole("button", { name: "Home", exact: true })).toHaveAttribute(
      "aria-current",
      "page",
    );
    await expect(page.getByTestId("rail").getByRole("button", { name: "orders", exact: true })).not.toHaveAttribute(
      "aria-current",
      "page",
    );
    await expect(page).toHaveURL(/#\/$/);
  });
});
