// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * barrier-shamir.spec.ts (real-backend DOM tier)
 *
 * Drives the real UI against a live Shamir-sealed qrdbd to guard:
 *   - The init wizard collects every share holder (count equal to
 *     total_shares) locally before its Next is enabled. The admin enters
 *     each holder from a username, a role and a CSR generated offline; the
 *     one ceremony.initialize call (with the SO PIN and user PIN) enrols
 *     them all and returns each issued certificate, which the admin hands
 *     to the holder out of band.
 *   - After initialization, the completion step shows each holder's
 *     certificate and the claim instructions — no share is ever displayed
 *     in the UI: each holder claims its sealed envelope with its own keys
 *     from the qrdb CLI or the desktop app.
 *   - The "Open Database" button is immediately available.
 *   - Seal Manager shows the Share Holders panel and points a seal to the
 *     holder quorum, with the real M-of-N counts.
 *
 * CSR generation: each test generates a fresh EC P-256 CSR using openssl
 * via a child_process exec, so the spec exercises the real server-side CSR
 * signing path. The private keys are discarded after the test.
 */

import { test, expect, type Page, type Response } from "@playwright/test";
import { execSync } from "child_process";
import { mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import {
  startDaemon,
  stopDaemon,
  waitForHealthy,
  UI_BASE_URL,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

// ---------------------------------------------------------------------------
// CSR generation helper
// ---------------------------------------------------------------------------

interface GeneratedCSR {
  csrPem: string;
  keyDir: string;
}

/**
 * Generates an EC P-256 private key and a matching CSR using openssl.
 * Returns the CSR PEM and the temp directory (caller must clean up via
 * rmSync(keyDir, { recursive: true, force: true })).
 */
function generateCSR(cn: string): GeneratedCSR {
  const keyDir = mkdtempSync(join(tmpdir(), "qrdb-csr-"));
  const keyPath = join(keyDir, "key.pem");
  const csrPath = join(keyDir, "csr.pem");
  execSync(`openssl ecparam -name prime256v1 -genkey -noout -out "${keyPath}" 2>/dev/null`);
  execSync(
    `openssl req -new -key "${keyPath}" -out "${csrPath}" -subj "/CN=${cn}" 2>/dev/null`,
  );
  const csrPem = execSync(`cat "${csrPath}"`).toString().trim();
  return { csrPem, keyDir };
}

// ---------------------------------------------------------------------------
// Test setup
// ---------------------------------------------------------------------------

// Wizard defaults: 3-of-5 scheme (request params win over daemon config).
const THRESHOLD = 3;
const TOTAL = 5;

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  daemon = await startDaemon({ seal: "shamir", shamirThreshold: 2, shamirTotal: 3 });
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

const SO_PIN = "dom-so-pin-1";
const USER_PIN = "dom-user-pin-1";

/** Opens the wizard and advances past the barrier step in Shamir mode. */
async function toOfficersStep(page: Page): Promise<void> {
  await page.goto(UI_BASE_URL);
  await expect(page.getByRole("heading", { name: "Server Initialization" })).toBeVisible({ timeout: 15_000 });

  // Choose Shamir (wizard defaults to 3-of-5).
  await page.getByText("Shamir (M-of-N)").click();
  await page.getByRole("button", { name: "Next" }).click();
  await expect(page.getByRole("heading", { name: "Enrol Share Holders" })).toBeVisible({ timeout: 10_000 });
}

/**
 * Fills holder `i`'s form with a fresh CSR. Holders are collected locally:
 * the one ceremony.initialize call enrols them all.
 */
async function fillHolder(page: Page, i: number, csrDirs: string[]): Promise<void> {
  const { csrPem, keyDir } = generateCSR(`officer-${i + 1}`);
  csrDirs.push(keyDir);
  await page.getByTestId(`officer-username-${i}`).fill(`officer-${i + 1}`);
  await page.getByTestId(`officer-csr-${i}`).fill(csrPem);
}

/**
 * Fills every holder, then completes the admin step (generated credential,
 * SO PIN, user PIN) and initializes.
 */
async function initializeShamir(page: Page): Promise<void> {
  await toOfficersStep(page);
  const csrDirs: string[] = [];
  try {
    for (let i = 0; i < TOTAL; i++) {
      await fillHolder(page, i, csrDirs);
    }
  } finally {
    for (const dir of csrDirs) {
      rmSync(dir, { recursive: true, force: true });
    }
  }
  await page.getByTestId("officers-next-btn").click();

  await expect(page.getByRole("heading", { name: "Bootstrap Admin Credential" })).toBeVisible({ timeout: 10_000 });
  await page.getByTestId("admin-mode-generate").check();
  await page.getByTestId("so-pin-input").fill(SO_PIN);
  await page.getByTestId("so-pin-confirm-input").fill(SO_PIN);
  await page.getByTestId("user-pin-input").fill(USER_PIN);
  await page.getByTestId("user-pin-confirm-input").fill(USER_PIN);
  await page.getByTestId("admin-next-btn").click();

  await expect(page.getByRole("heading", { name: "Server Initialized" })).toBeVisible({ timeout: 30_000 });
}

test("shamir: wizard holder step gates Next until every holder is filled in", async ({ page }) => {
  await toOfficersStep(page);

  // Next is disabled: no holder filled in yet; the count reads 0/5.
  const next = page.getByTestId("officers-next-btn");
  await expect(next).toBeDisabled();
  await expect(next).toContainText(`(0/${TOTAL})`);

  const csrDirs: string[] = [];
  try {
    for (let i = 0; i < TOTAL; i++) {
      await fillHolder(page, i, csrDirs);
      if (i < TOTAL - 1) {
        await expect(next).toContainText(`(${i + 1}/${TOTAL})`);
        await expect(next).toBeDisabled();
      }
    }
  } finally {
    for (const dir of csrDirs) {
      rmSync(dir, { recursive: true, force: true });
    }
  }

  // Every holder filled in: Next is enabled.
  await expect(next).toBeEnabled({ timeout: 5_000 });
});

test("shamir: initializing shows each holder's certificate and the claim instructions", async ({ page }) => {
  await initializeShamir(page);

  // NO individual share elements anywhere in the page.
  await expect(page.getByTestId("shamir-share")).toHaveCount(0);

  // Each holder's CA-issued certificate is shown.
  for (let i = 0; i < TOTAL; i++) {
    await expect(page.getByTestId(`holder-cert-officer-${i + 1}`)).toHaveValue(/BEGIN CERTIFICATE/);
  }

  // The status notice tells holders to claim with the CLI or the desktop app.
  await expect(page.getByRole("status").getByText(/qrdb barrier officer claim/)).toBeVisible();

  // "Open Database" is immediately enabled.
  const openBtn = page.getByTestId("open-database-btn");
  await expect(openBtn).toBeEnabled();

  await waitForHealthy(daemon!);
  await openBtn.click();

  // App shell loaded.
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: 20_000 });
});

test("shamir: after init, Seal Manager shows the Share Holders panel and the holder quorum", async ({ page }) => {
  await initializeShamir(page);

  const openBtn = page.getByTestId("open-database-btn");
  await expect(openBtn).toBeEnabled();
  await waitForHealthy(daemon!);
  await openBtn.click();

  // Navigate to Seal Manager.
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: 20_000 });
  await page.getByText("Seal Manager").first().click();
  await expect(page.getByRole("heading", { name: "Seal Manager" })).toBeVisible();
  await expect(page.getByText("Unsealed").first()).toBeVisible();

  // The Share Holders panel lists the five enrolled holders.
  await expect(page.getByRole("heading", { name: "Share Holders" })).toBeVisible();
  await expect(page.getByTestId("seal-manager-officers-table").locator("tbody tr")).toHaveCount(TOTAL);

  // A single admin cannot seal a Shamir barrier, and the page takes no share:
  // it points to the holder quorum (the quorum seal itself is covered by the
  // real-backend tier, where holders submit with the CLI).
  await expect(page.getByRole("button", { name: "Seal", exact: true })).toHaveCount(0);
  const note = page.getByTestId("seal-quorum-note");
  await expect(note).toContainText(`${THRESHOLD}`);
  await expect(note).toContainText(`${TOTAL} must submit`);
  await expect(note).toContainText("qrdb barrier quorum submit --op seal");
  await expect(page.getByTestId("seal-vote-input")).toHaveCount(0);
});

test("shamir: Seal Manager generates, reports and deletes the recovery key", async ({ page }) => {
  await initializeShamir(page);

  const openBtn = page.getByTestId("open-database-btn");
  await expect(openBtn).toBeEnabled();
  await waitForHealthy(daemon!);
  await openBtn.click();

  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: 20_000 });
  await page.getByText("Seal Manager").first().click();
  await expect(page.getByRole("heading", { name: "Seal Manager" })).toBeVisible();

  // No recovery key yet: the panel says so and offers to generate one.
  const status = page.getByTestId("recovery-key-status");
  await expect(status).toContainText("No recovery key", { timeout: 20_000 });

  // Generating with no recovery holders enrolled is refused, and the page
  // says what failed.
  await page.getByTestId("recovery-key-threshold-input").fill("2");
  await page.getByTestId("recovery-key-so-pin-input").fill(SO_PIN);
  await page.getByTestId("recovery-key-generate-btn").click();
  await expect(page.getByTestId("recovery-key-generate-error")).toContainText("Generating the recovery key failed");

  // Enrol two recovery holders through the page.
  const keyDirs: string[] = [];
  try {
    for (const name of ["rec-holder-a", "rec-holder-b"]) {
      const { csrPem, keyDir } = generateCSR(name);
      keyDirs.push(keyDir);
      if (!(await page.getByTestId("ro-username-input").isVisible())) {
        await page.getByTestId("toggle-register-recovery-officer-btn").click();
      }
      await page.getByTestId("ro-username-input").fill(name);
      await page.getByTestId("ro-role-select").selectOption("custodian");
      await page.getByTestId("ro-csr-input").fill(csrPem);
      await page.getByTestId("ro-register-btn").click();
      await expect(page.getByTestId("ro-reg-cert-output")).toHaveValue(/BEGIN CERTIFICATE/);
    }
  } finally {
    for (const d of keyDirs) rmSync(d, { recursive: true, force: true });
  }

  // Generate at 2 of 2: the result is share-free and points to the CLI claim.
  await page.getByTestId("recovery-key-threshold-input").fill("2");
  await page.getByTestId("recovery-key-so-pin-input").fill(SO_PIN);
  await page.getByTestId("recovery-key-generate-btn").click();
  const result = page.getByTestId("recovery-key-result");
  await expect(result).toContainText("2 of 2 recovery holders");
  await expect(result).toContainText("qrdb barrier officer claim --domain recovery");
  await expect(status).toContainText("A recovery key exists");
  await expect(page.getByTestId("recovery-key-generate-form")).toHaveCount(0);

  // The server holds the key: a refresh reads it back, and the page agrees.
  expect(await refreshRecoveryStatus(page)).toBe(true);
  await expect(status).toContainText("A recovery key exists");

  // Delete asks first; cancelling sends no deletion and keeps the key on
  // the server.
  const deletes: string[] = [];
  page.on("request", (req) => {
    if (req.method() === "DELETE" && req.url().endsWith(RECOVERY_PATH)) deletes.push(req.url());
  });
  await page.getByTestId("recovery-key-delete-btn").click();
  const modal = page.getByRole("dialog");
  await expect(modal).toContainText("Delete the recovery key?");
  await modal.getByRole("button", { name: "Cancel" }).click();
  expect(await refreshRecoveryStatus(page)).toBe(true);
  expect(deletes).toHaveLength(0);
  await expect(status).toContainText("A recovery key exists");

  // A status read still in flight when the deletion starts must not undo
  // it: hold a refresh's (has_keys=true) answer until the delete is done.
  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  let fetched!: () => void;
  const staleFetched = new Promise<void>((r) => (fetched = r));
  await page.route(
    `**${RECOVERY_PATH}/status`,
    async (route) => {
      const stale = await route.fetch();
      fetched();
      await held;
      await route.fulfill({ response: stale });
    },
    { times: 1 },
  );
  const staleResp = page.waitForResponse(isRecoveryStatusGET);
  await page.getByTestId("recovery-key-refresh-btn").click();
  await staleFetched;

  // Confirming deletes it, with the SO PIN deletion requires.
  await page.getByTestId("recovery-key-delete-so-pin-input").fill(SO_PIN);
  await page.getByTestId("recovery-key-delete-btn").click();
  const deleted = page.waitForResponse((r) => r.request().method() === "DELETE" && r.url().endsWith(RECOVERY_PATH));
  await page.getByRole("dialog").getByRole("button", { name: "Delete Recovery Key" }).click();
  expect((await deleted).ok()).toBe(true);
  await expect(status).toContainText("No recovery key");

  release();
  expect(((await (await staleResp).json()) as { has_keys: boolean }).has_keys).toBe(true);
  // Give the page time to (wrongly) apply the stale answer, then check it did not.
  await page.waitForTimeout(500);
  await expect(status).toContainText("No recovery key");

  // The server no longer holds the key, and the page agrees.
  expect(await refreshRecoveryStatus(page)).toBe(false);
  await expect(status).toContainText("No recovery key");
  await expect(page.getByTestId("recovery-key-generate-form")).toBeVisible();
});

const RECOVERY_PATH = "/v1/barrier/recovery";

function isRecoveryStatusGET(r: Response): boolean {
  return r.request().method() === "GET" && r.url().endsWith(`${RECOVERY_PATH}/status`);
}

/**
 * refreshRecoveryStatus clicks the panel's refresh and returns the server's
 * has_keys from the status response, so a test compares the page with what
 * the server says rather than with what the page assumed.
 */
async function refreshRecoveryStatus(page: Page): Promise<boolean> {
  const respP = page.waitForResponse(isRecoveryStatusGET);
  await page.getByTestId("recovery-key-refresh-btn").click();
  const resp = await respP;
  expect(resp.ok()).toBe(true);
  return ((await resp.json()) as { has_keys: boolean }).has_keys;
}
