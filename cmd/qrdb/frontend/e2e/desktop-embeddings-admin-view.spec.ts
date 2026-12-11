/**
 * Embeddings as a delegated admin view on the desktop (Wails) transport. The
 * desktop's admin-view probes apply the web mode's rule (see
 * web-mode-embeddings.spec.ts): an embedding service the server reports
 * absent is not a refusal, keeps its page, and grants nothing, so a caller
 * refused every other admin route gets no admin section.
 */
import { test, expect, secondLaunchEmbeddedState } from "./fixtures/wails-mock.ts";

const LOAD_TIMEOUT = 15_000;

/** The embedded server's answer when it has no embedding service. */
const ABSENT = "embedded: EmbeddingServicer must not be nil";

/** Every admin route's binding but the embeddings one, each refused. */
const otherAdminRefusals: Record<string, string> = Object.fromEntries(
  [
    "AdminBinding.GetTopology",
    "AdminBinding.Peers",
    "TenantBinding.List",
    "RebalanceBinding.GetImbalanceReport",
    "UserBinding.List",
    "RoleBinding.List",
    "GroupBinding.List",
    "ABACPolicyBinding.List",
    "VolumePoolBinding.List",
    "CertBinding.List",
    "CredentialBinding.List",
    "TenantBinding.DEKStatus",
    "BackupBinding.List",
    "AuditBinding.Query",
  ].map((method) => [method, "permission denied"]),
);

test.describe("desktop: a user who may only list models", () => {
  test.use({ mockState: { ...secondLaunchEmbeddedState, errors: otherAdminRefusals } });

  test("sees Embeddings", async ({ page }) => {
    await page.goto("/");

    const aside = page.locator("aside");
    await expect(aside.getByText("Embeddings", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(aside.getByText("Users", { exact: true })).toHaveCount(0);
  });
});

test.describe("desktop: a server with no embedding service", () => {
  test.use({
    mockState: {
      ...secondLaunchEmbeddedState,
      errors: { ...otherAdminRefusals, "EmbeddingBinding.ListModels": ABSENT },
    },
  });

  test("grants no admin section", async ({ page }) => {
    await page.goto("/");

    const aside = page.locator("aside");
    await expect(aside.getByRole("group", { name: "Data", exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await expect(aside.getByText("Embeddings", { exact: true })).toHaveCount(0, { timeout: LOAD_TIMEOUT });
    await expect(aside.getByText("Users", { exact: true })).toHaveCount(0);
  });
});

test.describe("desktop: an admin on a server with no embedding service", () => {
  test.use({
    mockState: { ...secondLaunchEmbeddedState, errors: { "EmbeddingBinding.ListModels": ABSENT } },
  });

  test("still sees Embeddings", async ({ page }) => {
    await page.goto("/");

    const aside = page.locator("aside");
    await expect(aside.getByText("Users", { exact: true })).toBeVisible({ timeout: LOAD_TIMEOUT });
    await aside.getByText("Embeddings", { exact: true }).click();
    await expect(page.getByTestId("embeddings-absent")).toBeVisible({ timeout: LOAD_TIMEOUT });
  });
});
