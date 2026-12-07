// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * DOM tier: Access > Invitations against a live qrdbd.
 *
 * An invitation is seeded over REST (POST /users/invite), the Invitations
 * page lists the pending account, Reissue issues a fresh token, the FIRST
 * token is then refused by POST /invitations/redeem while the reissued one
 * redeems, and the redeemed account leaves the list.
 */

import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test, expect } from "@playwright/test";
import {
  daemonRequest,
  startDaemon,
  stopDaemon,
  waitForHealthy,
  UI_BASE_URL,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;

const INVITEE = "e2e-reissue-invitee";

let daemon: DomDaemon | null = null;

test.beforeEach(async () => {
  // Invitations are wired only on an initialized server (a user service over
  // a tenant store): run the first-boot ceremony before the UI connects.
  daemon = await startDaemon({ seal: "none-committed" });
  await initializeCeremony(daemon);
  await waitForHealthy(daemon);
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

// Runs the first-boot ceremony (what `qrdb init` does) with the none
// strategy and a server-generated admin credential this throwaway daemon
// discards.
async function initializeCeremony(d: DomDaemon): Promise<void> {
  const res = await daemonRequest(d.adminUrl, "POST", "/v1/ceremony/initialize", {
    so_pin: "so-pin-dom-e2e",
    user_pin: "user-pin-dom-e2e",
    admin_generate: true,
  });
  if (res.status >= 300) {
    throw new Error(`ceremony initialize returned ${res.status}: ${res.text.slice(0, 300)}`);
  }
}

/** Generates a P-256 key and a CSR over it with openssl; returns the CSR PEM. */
function makeCSR(commonName: string): string {
  const dir = mkdtempSync(join(tmpdir(), "qrdb-reissue-"));
  try {
    const csr = join(dir, "req.csr");
    execFileSync(
      "openssl",
      [
        "req",
        "-new",
        "-newkey",
        "ec",
        "-pkeyopt",
        "ec_paramgen_curve:P-256",
        "-nodes",
        "-keyout",
        join(dir, "key.pem"),
        "-out",
        csr,
        "-subj",
        `/CN=${commonName}`,
      ],
      { stdio: "pipe" },
    );
    return readFileSync(csr, "utf8");
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

/** POST /invitations/redeem with a fresh CSR; returns the HTTP status and body. */
async function redeem(
  d: DomDaemon,
  tenantID: string,
  token: string,
): Promise<{ status: number; text: string }> {
  const res = await daemonRequest(d.adminUrl, "POST", "/invitations/redeem", {
    tenantID,
    token,
    csrPEM: makeCSR(INVITEE),
  });
  return { status: res.status, text: res.text };
}

test("reissue in Access > Invitations supersedes the first token (UI ↔ live daemon)", async ({
  page,
}) => {
  expect(daemon).not.toBeNull();

  // --- Seed -----------------------------------------------------------------------
  const seeded = await daemonRequest(daemon!.adminUrl, "POST", "/users/invite", {
    username: INVITEE,
  });
  const sj = seeded.json as { token?: string; tenantID?: string; tenant_id?: string } | null;
  expect(
    seeded.status,
    `POST /users/invite: ${seeded.status} ${seeded.text.slice(0, 300)}`,
  ).toBeLessThan(300);
  const firstToken = sj?.token ?? "";
  expect(firstToken).not.toBe("");
  const tenantID = sj?.tenantID ?? sj?.tenant_id ?? "";
  expect(tenantID).not.toBe("");

  // --- List -----------------------------------------------------------------------
  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByRole("button", { name: "Invitations", exact: true }).click();
  await expect(page.getByTestId("invitations-page")).toBeVisible({ timeout: LOAD_TIMEOUT });
  const reissueRow = page.getByRole("button", { name: `Reissue invitation for ${INVITEE}` });
  await expect(reissueRow).toBeVisible({ timeout: LOAD_TIMEOUT });

  // --- Reissue --------------------------------------------------------------------
  await reissueRow.click();
  const sheet = page.getByTestId("invitation-reissue-sheet");
  await expect(sheet.getByTestId("invitation-reissue-detail")).toContainText(INVITEE);
  await sheet.getByTestId("invitation-reissue").click();
  await page.getByTestId("invitation-reissue-confirm-confirm").click();
  const result = page.getByTestId("invitation-reissued");
  try {
    await expect(result).toBeVisible({ timeout: LOAD_TIMEOUT });
  } catch (err) {
    const shown = await page.getByTestId("invitation-reissue-error").allInnerTexts();
    throw new Error(`reissue failed; error shown: ${JSON.stringify(shown)}\n${err}`, {
      cause: err,
    });
  }
  await expect(page.getByTestId("invitation-reissue-warning")).toHaveCount(0);
  const secondToken = (await page.getByTestId("invitation-reissued-token").innerText()).trim();
  expect(secondToken).not.toBe("");
  expect(secondToken).not.toBe(firstToken);
  await expect(page.getByTestId("invitation-reissued-tenant")).toHaveText(tenantID);
  await expect(page.getByTestId("invitation-reissued-expires")).not.toBeEmpty();
  await page.getByTestId("invitation-reissued-done").click();

  // --- Redeem ---------------------------------------------------------------------
  const first = await redeem(daemon!, tenantID, firstToken);
  expect(
    first.status,
    `the first token still redeemed: ${first.text.slice(0, 300)}`,
  ).toBeGreaterThanOrEqual(400);
  const second = await redeem(daemon!, tenantID, secondToken);
  expect(
    second.status,
    `the reissued token was refused: ${second.status} ${second.text.slice(0, 300)}`,
  ).toBeLessThan(300);

  // --- List after redemption ------------------------------------------------------
  await page.getByTestId("invitations-refresh").click();
  await expect(page.getByTestId("invitations-empty")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await expect(page.getByRole("button", { name: `Reissue invitation for ${INVITEE}` })).toHaveCount(
    0,
  );
});
