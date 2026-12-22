// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * tenant-metadata-roundtrip.spec.ts (real-backend DOM tier)
 *
 * Row webui-tenant-metadata (#1890): the tenant detail edits description and
 * metadata (TenantDetail → client.tenants.update, RestClient through the
 * Vite proxy) against a live qrdbd, and every outcome is checked on the
 * server over REST (GET /v1/tenants/{id}).
 *
 * Modes (ruling 1350). startDaemon boots a single-node Raft group unless
 * told otherwise (dom-daemon.ts passes --peers/--raft-address and no
 * --mode, and qrdbd's --mode defaults to "raft"). So the single-node tests
 * run twice: once on that default raft node and once on a daemon started
 * with mode "standalone" (--mode standalone, the raft-free data plane).
 * The last describe runs a 3-node raft cluster and reads the saved
 * metadata back from every node.
 *
 *   1. description and metadata saved in the UI are what the server
 *      returns, and a reload shows them;
 *   2. clearing both sends "" and {} and the server reports both absent;
 *   3. a metadata value one byte over the server's bound (256) shows the
 *      server's refusal and stores nothing;
 *   4. (3 nodes) metadata saved on node 1 reads back from every node.
 */

import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  test,
  expect,
  type APIRequestContext,
  type Page,
} from "@playwright/test";
import {
  startDaemon,
  stopDaemon,
  waitForHealthy,
  UI_BASE_URL,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";
import {
  startCluster,
  stopCluster,
  type DomCluster,
} from "./fixtures/dom-cluster.ts";

const LOAD_TIMEOUT = 15_000;

const TENANT_ID = "acme";
const TENANT_NAME = "Acme Corp";
const DESCRIPTION = "Billing tenant";
// Keys must match the server's [a-z0-9._-] rule.
const METADATA = { cost_center: "cc-1", region: "eu-west" } as const;
// tenant.MaxMetadataValueBytes is 256.
const OVER_BOUND_VALUE = "v".repeat(257);

/**
 * Runs the first-boot ceremony over the sealed-window REST endpoint, which
 * brings the system barrier up. A refusal names the server's reason.
 */
async function runFirstBoot(d: DomDaemon): Promise<void> {
  const https = await import("https");
  await new Promise<void>((resolve, reject) => {
    const body = JSON.stringify({
      so_pin: "dom-tenant-so-pin",
      user_pin: "dom-tenant-user-pin",
      admin_generate: true,
    });
    const req = https.default.request(
      `${d.adminUrl}/v1/ceremony/initialize`,
      {
        method: "POST",
        rejectUnauthorized: false,
        headers: {
          "Content-Type": "application/json",
          "Content-Length": Buffer.byteLength(body),
        },
      },
      (res) => {
        let text = "";
        res.setEncoding("utf8");
        res.on("data", (chunk: string) => (text += chunk));
        res.on("end", () => {
          if (res.statusCode && res.statusCode < 300) resolve();
          else
            reject(
              new Error(
                `ceremony initialize returned ${res.statusCode}: ${text}`,
              ),
            );
        });
      },
    );
    req.on("error", reject);
    req.end(body);
  });
}

/**
 * Returns the PEM of a fresh EC P-256 CSR for `cn`, made with openssl in a
 * temp dir that is removed before returning: the key is never kept.
 */
function generateCSR(cn: string): string {
  const dir = mkdtempSync(join(tmpdir(), "qrdb-csr-"));
  try {
    const keyPath = join(dir, "key.pem");
    const csrPath = join(dir, "csr.pem");
    execFileSync("openssl", [
      "ecparam",
      "-name",
      "prime256v1",
      "-genkey",
      "-noout",
      "-out",
      keyPath,
    ]);
    execFileSync("openssl", [
      "req",
      "-new",
      "-key",
      keyPath,
      "-out",
      csrPath,
      "-subj",
      `/CN=${cn}`,
    ]);
    return readFileSync(csrPath, "utf8").trim();
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

/** Expects a toast of the given kind whose text matches; returns it. */
async function expectToast(
  page: Page,
  kind: "success" | "error",
  text: string | RegExp,
) {
  const toast = page
    .locator(`.toast .alert-${kind}`)
    .filter({ hasText: text })
    .last();
  try {
    await expect(toast).toBeVisible({ timeout: LOAD_TIMEOUT });
  } catch (err) {
    const shown = await page.locator(".toast .alert").allInnerTexts();
    throw new Error(
      `expected ${kind} toast ${String(text)}; toasts: ${JSON.stringify(shown)}\n${err}`,
      { cause: err },
    );
  }
  return toast;
}

/** Loads the app shell and opens the Tenants admin view. */
async function openTenantsView(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
  await page.getByRole("button", { name: "Tenants", exact: true }).click();
  await expect(page.getByRole("button", { name: "Create Tenant" })).toBeVisible(
    { timeout: LOAD_TIMEOUT },
  );
}

/** Creates the prefix-isolation tenant with its first admin's CSR. */
async function createTenant(page: Page): Promise<void> {
  await page.getByRole("button", { name: "Create Tenant" }).click();
  await expect(
    page.getByRole("heading", { name: "Create Tenant" }),
  ).toBeVisible();
  await page.locator("#tenant-id").fill(TENANT_ID);
  await page.locator("#tenant-name").fill(TENANT_NAME);
  await page.getByTestId("create-tenant-admin-username").fill("acme-admin");
  await page.getByTestId("create-tenant-admin-kind-csr").click();
  await page
    .getByTestId("create-tenant-admin-csr")
    .fill(generateCSR("acme-admin"));
  await page.getByRole("button", { name: "Create", exact: true }).click();
  await expectToast(page, "success", `Tenant "${TENANT_NAME}" created.`);
  await page.getByTestId("create-tenant-admin-result-done").click();
}

/**
 * Opens the tenant detail by clicking the list row showing `name`. The
 * locator is the table cell: a bare getByText(name) also matches the create
 * toast (Tenant "<name>" created.), and while the list re-read the create
 * started is still in flight (a 3-node cluster can take seconds to answer
 * the create) the toast is the only match, so the click opened nothing.
 */
async function openTenant(page: Page, name: string): Promise<void> {
  await page.getByRole("cell", { name, exact: true }).click();
  await expect(
    page.getByRole("heading", { name: `Tenant Quotas — ${TENANT_ID}` }),
  ).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByTestId("tenant-description")).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

/** Fills the description and the metadata entries (on an empty editor). */
async function fillDescriptive(page: Page): Promise<void> {
  await page.getByTestId("tenant-description-input").fill(DESCRIPTION);
  const entries = Object.entries(METADATA);
  for (let i = 0; i < entries.length; i++) {
    await page.getByTestId("tenant-metadata-add").click();
    await page.getByTestId(`tenant-metadata-key-${i}`).fill(entries[i][0]);
    await page.getByTestId(`tenant-metadata-value-${i}`).fill(entries[i][1]);
  }
}

async function save(page: Page): Promise<void> {
  await page.getByTestId("tenant-info-save").click();
}

/** GET /v1/tenants/{id} on one node. */
async function serverTenant(request: APIRequestContext, adminUrl: string) {
  const resp = await request.get(`${adminUrl}/v1/tenants/${TENANT_ID}`);
  return {
    status: resp.status(),
    body: resp.ok() ? ((await resp.json()) as Record<string, unknown>) : null,
  };
}

for (const mode of ["raft", "standalone"] as const) {
  test.describe(`tenant description and metadata, one node (${mode})`, () => {
    let daemon: DomDaemon | null = null;

    test.beforeEach(async () => {
      // Tenant onboarding issues the first admin's certificate, which needs
      // the barrier's cert provider: boot a committed, unencrypted barrier
      // and run the first-boot ceremony ("qrdb init").
      daemon = await startDaemon({ seal: "none-committed", mode });
      await runFirstBoot(daemon);
      await waitForHealthy(daemon);
    });

    test.afterEach(async () => {
      await stopDaemon(daemon);
      daemon = null;
    });

    test("description and metadata round-trip through the server (UI ↔ live daemon)", async ({
      page,
      request,
    }) => {
      const adminUrl = daemon!.adminUrl;
      if (mode === "standalone") {
        // The daemon really runs standalone, not the raft default.
        const caps = await request.get(`${adminUrl}/capabilities`);
        expect(caps.ok(), `GET /capabilities ${caps.status()}`).toBeTruthy();
        expect(((await caps.json()) as { mode?: string }).mode).toBe(
          "standalone",
        );
      }
      await openTenantsView(page);
      await createTenant(page);
      await openTenant(page, TENANT_NAME);

      await expect(page.getByTestId("tenant-description")).toHaveText(
        "No description",
      );
      await fillDescriptive(page);
      await save(page);
      await expectToast(page, "success", `Tenant "${TENANT_ID}" updated.`);

      const { status, body } = await serverTenant(request, adminUrl);
      expect(status).toBe(200);
      expect(body!.description).toBe(DESCRIPTION);
      expect(body!.metadata).toEqual(METADATA);

      // A reload reads them back from the server.
      await openTenantsView(page);
      await expect(
        page.getByRole("row").filter({ hasText: TENANT_ID }),
      ).toContainText(DESCRIPTION, { timeout: LOAD_TIMEOUT });
      await openTenant(page, TENANT_NAME);
      await expect(page.getByTestId("tenant-description")).toHaveText(
        DESCRIPTION,
      );
      const rows = page.getByTestId("tenant-metadata-table").locator("tbody tr");
      await expect(rows).toHaveCount(2);
      await expect(rows.nth(0)).toContainText("cost_center");
      await expect(rows.nth(0)).toContainText("cc-1");
      await expect(rows.nth(1)).toContainText("region");
      await expect(rows.nth(1)).toContainText("eu-west");
    });

    test("clear round-trips: the server reports both absent", async ({
      page,
      request,
    }) => {
      const adminUrl = daemon!.adminUrl;
      await openTenantsView(page);
      await createTenant(page);
      await openTenant(page, TENANT_NAME);
      await fillDescriptive(page);
      await save(page);
      await expectToast(page, "success", `Tenant "${TENANT_ID}" updated.`);
      await expect(page.getByTestId("tenant-description")).toHaveText(
        DESCRIPTION,
      );

      await page.getByTestId("tenant-description-input").fill("");
      await page.getByTestId("tenant-metadata-remove-1").click();
      await page.getByTestId("tenant-metadata-remove-0").click();
      await expect(page.getByTestId("tenant-metadata-row-0")).toHaveCount(0);
      await save(page);
      await expectToast(page, "success", `Tenant "${TENANT_ID}" updated.`);
      await expect(page.getByTestId("tenant-description")).toHaveText(
        "No description",
      );
      await expect(page.getByTestId("tenant-metadata-empty")).toHaveText(
        "No metadata",
      );

      const { status, body } = await serverTenant(request, adminUrl);
      expect(status).toBe(200);
      expect(body!).not.toHaveProperty("description");
      expect(body!).not.toHaveProperty("metadata");
    });

    test("an over-bound value shows the server's refusal and stores nothing", async ({
      page,
      request,
    }) => {
      const adminUrl = daemon!.adminUrl;
      await openTenantsView(page);
      await createTenant(page);
      await openTenant(page, TENANT_NAME);

      await page.getByTestId("tenant-description-input").fill(DESCRIPTION);
      await page.getByTestId("tenant-metadata-add").click();
      await page.getByTestId("tenant-metadata-key-0").fill("note");
      await page.getByTestId("tenant-metadata-value-0").fill(OVER_BOUND_VALUE);
      await save(page);

      // The toast carries the server's own refusal, not a generic message.
      const toast = await expectToast(page, "error", /metadata value/i);
      await expect(toast).toContainText("256");
      await expect(
        page.getByText(`Tenant "${TENANT_ID}" updated.`),
      ).toHaveCount(0);
      // The form keeps the edits; the Details card keeps the server's state.
      await expect(page.getByTestId("tenant-metadata-value-0")).toHaveValue(
        OVER_BOUND_VALUE,
      );
      await expect(page.getByTestId("tenant-description")).toHaveText(
        "No description",
      );

      // Nothing was written, not even the valid description.
      const { status, body } = await serverTenant(request, adminUrl);
      expect(status).toBe(200);
      expect(body!).not.toHaveProperty("description");
      expect(body!).not.toHaveProperty("metadata");
    });
  });
}

test.describe("tenant metadata on a 3-node raft cluster", () => {
  let cluster: DomCluster | null = null;

  test.beforeEach(async () => {
    // Node 1 serves on the Vite proxy's target port, so the UI talks to it.
    // A seal-off node builds no tenant onboarding service (POST /v1/tenants
    // answers 501), so the cluster runs a passphrase barrier, as the
    // single-node cases run a committed barrier.
    cluster = await startCluster(3, { seal: "passphrase" });
  });

  test.afterEach(async () => {
    await stopCluster(cluster);
    cluster = null;
  });

  test("metadata saved on node 1 reads back from every node", async ({
    page,
    request,
  }) => {
    await openTenantsView(page);
    await createTenant(page);
    await openTenant(page, TENANT_NAME);
    await fillDescriptive(page);
    await save(page);
    await expectToast(page, "success", `Tenant "${TENANT_ID}" updated.`);

    expect(cluster!.adminUrls).toHaveLength(3);
    for (const url of cluster!.adminUrls) {
      // A follower applies the committed entry shortly after node 1 answers.
      await expect
        .poll(async () => (await serverTenant(request, url)).body, {
          message: `GET ${url}/v1/tenants/${TENANT_ID}`,
          timeout: LOAD_TIMEOUT,
        })
        .toMatchObject({ description: DESCRIPTION, metadata: METADATA });
    }
  });
});
