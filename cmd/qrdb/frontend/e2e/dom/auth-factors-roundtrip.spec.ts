// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * auth-factors-roundtrip.spec.ts (real-backend DOM tier)
 *
 * Drives Access > Auth Factors against a live qrdbd (committed "none"
 * barrier initialized through /v1/ceremony/initialize, auth off →
 * system-admin context) and checks every change on the server:
 *
 *   1. A user with no factors shows the empty state, which offers enrolment.
 *   2. Enrol an mTLS factor from a pasted PEM certificate; the server holds
 *      the SHA-256 of the certificate's DER as its credential.
 *   3. Relabel it; the server returns the new label.
 *   4. Enrol a FIDO2 factor from a base64 credential, then rotate it; the
 *      old one is revoked, the replacement active.
 *   5. A credential that is neither PEM nor base64 is refused in the form.
 *   6. Revoke the mTLS factor; then revoke the last active factor, which the
 *      confirmation names as the last one; both stay listed as revoked.
 *
 * The user id is a Snowflake above 2^53, so the test reads the server's
 * factor list as text and never lets JSON.parse round user_id.
 */

import { test, expect, type APIRequestContext, type Page } from "@playwright/test";
import { execFileSync } from "node:child_process";
import { createHash, X509Certificate } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  startDaemon,
  stopDaemon,
  UI_BASE_URL,
  waitForHealthy,
  type DomDaemon,
} from "./fixtures/dom-daemon.ts";

const LOAD_TIMEOUT = 15_000;
const USERNAME = "factor-holder";

let daemon: DomDaemon | null = null;

test.beforeEach(async ({ request }) => {
  daemon = await startDaemon({ seal: "none-committed" });
  const resp = await request.post(`${daemon.adminUrl}/v1/ceremony/initialize`, {
    data: { so_pin: "auth-factors-so-pin", user_pin: "auth-factors-user-pin", admin_generate: true },
  });
  expect(resp.ok(), `ceremony initialize: ${resp.status()} ${await resp.text()}`).toBeTruthy();
  await waitForHealthy(daemon);
});

test.afterEach(async () => {
  await stopDaemon(daemon);
  daemon = null;
});

async function expectToast(page: Page, kind: "success" | "error", text: string | RegExp): Promise<void> {
  await expect(page.locator(`.toast .alert.alert-${kind}`).filter({ hasText: text }).last()).toBeVisible({
    timeout: LOAD_TIMEOUT,
  });
}

interface WireFactor {
  id: string;
  user_id: string;
  type: string;
  label?: string;
  credential: string;
  revoked_at?: string;
}

/** The user's factors on the live server, user_id kept a string. */
async function serverFactors(request: APIRequestContext, adminUrl: string, userId: string): Promise<WireFactor[]> {
  const resp = await request.get(`${adminUrl}/v1/users/factors/list?user_id=${userId}`);
  const text = await resp.text();
  expect(resp.ok(), `GET /v1/users/factors/list: ${resp.status()} ${text}`).toBeTruthy();
  const body = JSON.parse(text.replace(/"user_id":(\d+)/g, '"user_id":"$1"')) as { factors?: WireFactor[] };
  return body.factors ?? [];
}

/** A self-signed certificate as PEM, and the SHA-256 of its DER in base64. */
function selfSignedCert(): { pem: string; credential: string } {
  const dir = mkdtempSync(join(tmpdir(), "qrdb-factor-cert-"));
  try {
    const keyPath = join(dir, "key.pem");
    const certPath = join(dir, "cert.pem");
    execFileSync(
      "openssl",
      [
        "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256",
        "-nodes", "-keyout", keyPath, "-out", certPath,
        "-subj", `/CN=${USERNAME}`, "-days", "1",
      ],
      { stdio: "ignore" },
    );
    const pem = readFileSync(certPath, "utf8");
    const der = new X509Certificate(pem).raw;
    return { pem, credential: createHash("sha256").update(der).digest("base64") };
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test("auth factors enrol, relabel, rotate and revoke round-trip (UI ↔ live daemon)", async ({ page, request }) => {
  expect(daemon).not.toBeNull();
  const adminUrl = daemon!.adminUrl;
  const errors: string[] = [];
  page.on("pageerror", (err) => errors.push(err.message));

  const created = await request.post(`${adminUrl}/users`, {
    data: { username: USERNAME, email: `${USERNAME}@example.test`, tenant_id: "system", role_ids: [] },
  });
  const createdText = await created.text();
  expect(created.ok(), `POST /users: ${created.status()} ${createdText}`).toBeTruthy();
  const userId = String((JSON.parse(createdText) as { id: string }).id);
  expect(userId).toMatch(/^\d+$/);

  await page.goto(UI_BASE_URL);
  await expect(page.getByText("Seal Manager")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByRole("button", { name: "Auth Factors", exact: true }).click();
  await expect(page.getByTestId("auth-factors-page")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByTestId("auth-factors-user").selectOption(userId);

  // --- Empty state offers the first action --------------------------------
  await expect(page.getByText(`${USERNAME} has no auth factors yet.`)).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByTestId("auth-factors-empty-enrol").click();

  // --- Enrol mTLS from a PEM certificate ----------------------------------
  const cert = selfSignedCert();
  await expect(page.getByTestId("auth-factor-enrol-sheet")).toBeVisible();
  await page.getByTestId("auth-factor-type").selectOption("mtls");
  await page.getByTestId("auth-factor-label").fill("Work laptop");
  await page.getByTestId("auth-factor-credential").fill(cert.pem);
  await page.getByTestId("auth-factor-enrol-submit").click();
  await expectToast(page, "success", `Factor "Work laptop" enrolled for ${USERNAME}`);

  let factors = await serverFactors(request, adminUrl, userId);
  expect(factors).toHaveLength(1);
  const mtls = factors[0]!;
  expect(mtls.user_id).toBe(userId);
  expect(mtls.type).toBe("mtls");
  expect(mtls.label).toBe("Work laptop");
  expect(mtls.credential).toBe(cert.credential);

  // --- Relabel -------------------------------------------------------------
  await page.getByRole("cell", { name: "Work laptop", exact: true }).click();
  await expect(page.getByTestId("auth-factor-detail")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByTestId("auth-factor-relabel-value").fill("Desk laptop");
  await page.getByTestId("auth-factor-relabel").click();
  await expectToast(page, "success", `Factor "Desk laptop" relabelled`);
  const relabelled = await request.get(`${adminUrl}/v1/users/factors/${mtls.id}`);
  expect(relabelled.ok()).toBeTruthy();
  expect(await relabelled.text()).toContain('"label":"Desk laptop"');
  await page.keyboard.press("Escape");

  // --- A credential that is neither PEM nor base64 is refused --------------
  await page.getByTestId("auth-factors-enrol").click();
  await page.getByTestId("auth-factor-type").selectOption("fido2");
  await page.getByTestId("auth-factor-credential").fill("not base64!");
  await page.getByTestId("auth-factor-enrol-submit").click();
  await expect(page.getByText("Enter the credential in base64.")).toBeVisible();
  expect(await serverFactors(request, adminUrl, userId)).toHaveLength(1);

  // --- Enrol FIDO2, then rotate it -----------------------------------------
  await page.getByTestId("auth-factor-label").fill("Blue key");
  await page.getByTestId("auth-factor-credential").fill("AQIDBA==");
  await page.getByTestId("auth-factor-enrol-submit").click();
  await expectToast(page, "success", `Factor "Blue key" enrolled for ${USERNAME}`);

  await page.getByRole("cell", { name: "Blue key", exact: true }).click();
  await expect(page.getByTestId("auth-factor-detail")).toBeVisible({ timeout: LOAD_TIMEOUT });
  await page.getByTestId("auth-factor-rotate-type").selectOption("fido2");
  await page.getByTestId("auth-factor-rotate-credential").fill("BQYHCA==");
  await page.getByTestId("auth-factor-rotate").click();
  await expectToast(page, "success", /Factor "Blue key" rotated; .+ replaces it/);

  factors = await serverFactors(request, adminUrl, userId);
  expect(factors).toHaveLength(3);
  const fido = factors.filter((f) => f.type === "fido2");
  expect(fido.find((f) => f.credential === "AQIDBA==")?.revoked_at).toBeTruthy();
  const replacement = fido.find((f) => f.credential === "BQYHCA==");
  expect(replacement).toBeDefined();
  expect(replacement!.revoked_at).toBeFalsy();
  expect(replacement!.label).toBe("Blue key");

  // --- Revoke the mTLS factor (not the last) -------------------------------
  await page.getByRole("cell", { name: "Desk laptop", exact: true }).click();
  await page.getByTestId("auth-factor-revoke").click();
  await expect(page.getByTestId("auth-factor-revoke-confirm")).toContainText("can no longer sign in with it");
  await page.getByTestId("auth-factor-revoke-confirm-confirm").click();
  await expectToast(page, "success", `Factor "Desk laptop" revoked`);

  // --- Revoke the last active factor: the confirmation says so -------------
  await page.getByRole("row").filter({ hasText: "Active" }).getByRole("cell", { name: "Blue key", exact: true }).click();
  await page.getByTestId("auth-factor-revoke").click();
  await expect(page.getByTestId("auth-factor-revoke-confirm")).toContainText("last active factor");
  await page.getByTestId("auth-factor-revoke-confirm-confirm").click();
  await expectToast(page, "success", `Factor "Blue key" revoked`);

  factors = await serverFactors(request, adminUrl, userId);
  expect(factors).toHaveLength(3);
  for (const f of factors) expect(f.revoked_at, `factor ${f.id} revoked`).toBeTruthy();
  await expect(page.getByRole("cell", { name: "Revoked", exact: true })).toHaveCount(3);

  expect(errors).toEqual([]);
});
