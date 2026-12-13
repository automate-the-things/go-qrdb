// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * mtls-auth.spec.ts
 *
 * End-to-end mTLS *authentication* flow: real mTLS requests with Playwright's
 * per-origin clientCertificates, asserting the identity/authorization outcome.
 *
 * The admin credential is the one the first-boot ceremony issued from the
 * admin CSR (the authDaemon fixture runs `qrdb init`'s
 * POST /v1/ceremony/initialize before the daemon serves): the daemon writes
 * no admin certificate file of its own (docs/12-configuration.md,
 * auth.enabled).
 *
 * Daemon: auth-enabled=true (TLS listener defaults to verify-the-cert-if-given).
 * Management endpoints require an authenticated identity, so:
 *   - no client cert        -> 401 (unauthenticated)
 *   - admin client cert     -> 200, resolved as the ceremony-bound admin (CN=admin)
 */

import { test, expect } from "./fixtures/auth-daemon.ts";
import { promises as fsp } from "fs";

test.describe("mTLS authentication", () => {
  test("management endpoint rejects an unauthenticated (no client cert) request with 401", async ({
    request,
    authDaemon,
  }) => {
    const resp = await request.get(`${authDaemon.adminUrl}/users/list`);
    expect(resp.status()).toBe(401);
  });

  test("admin client certificate authenticates and authorizes the request (200 + admin identity)", async ({
    playwright,
    authDaemon,
  }) => {
    // A dedicated request context that presents the ceremony-issued admin
    // mTLS client certificate for the daemon's origin.
    const ctx = await playwright.request.newContext({
      ignoreHTTPSErrors: true,
      clientCertificates: [
        {
          origin: authDaemon.adminUrl,
          certPath: authDaemon.adminCertPath,
          keyPath: authDaemon.adminKeyPath,
        },
      ],
    });
    try {
      const resp = await ctx.get(`${authDaemon.adminUrl}/users/list`);
      expect(resp.status()).toBe(200);

      // Wire contract (pkg/api/rest/handlers_users.go): snake_case keys.
      const body = (await resp.json()) as {
        users: { username: string; tenant_id: string; lifecycle: string }[];
        total: number;
      };
      // The mTLS identity (CN=admin) is authorized to list users, and the
      // bootstrapped admin user is present in the system tenant.
      const admin = body.users.find((u) => u.username === "admin");
      expect(admin).toBeDefined();
      expect(admin?.tenant_id).toBe("system");
      expect(admin?.lifecycle).toBe("active");
    } finally {
      await ctx.dispose();
    }
  });

  test("the ceremony-issued admin client certificate is CN=admin and chains to the daemon CA", async ({
    authDaemon,
  }) => {
    // Sanity-check the material actually used for the authenticated request
    // above: the certificate the ceremony issued from the admin CSR, signed
    // by the CA the daemon wrote to ca.pem.
    const crypto = await import("crypto");
    const [adminPem, caPem] = await Promise.all([
      fsp.readFile(authDaemon.adminCertPath, "utf8"),
      fsp.readFile(authDaemon.caCertPath, "utf8"),
    ]);
    expect(adminPem).toBe(authDaemon.firstBoot.ceremony.admin_cert_pem);
    expect(authDaemon.firstBoot.ceremony.admin_credential_source).toBe("csr");
    const adminCert = new crypto.X509Certificate(adminPem);
    const caCert = new crypto.X509Certificate(caPem);
    expect(adminCert.subject).toContain("CN=admin");
    expect(adminCert.issuer).toBe(caCert.subject);
    expect(adminCert.verify(caCert.publicKey)).toBe(true);
  });
});
