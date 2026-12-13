// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * mtls-auth.spec.ts
 *
 * End-to-end mTLS *authentication* flow: real mTLS requests with Playwright's
 * per-origin clientCertificates, asserting the identity/authorization outcome.
 *
 * Daemon: auth-enabled=true (TLS listener defaults to verify-the-cert-if-given).
 * The daemon writes no admin certificate: the authDaemon fixture runs the
 * first-boot ceremony (what `qrdb init` does), which issues and binds the
 * bootstrap admin's credential (docs/12-configuration.md) and returns it; the
 * fixture saves the client's copy outside the data directory, as an operator
 * saves `qrdb init`'s. Management endpoints require an authenticated identity:
 *   - no client cert                    -> 401 (unauthenticated)
 *   - ceremony-issued admin client cert -> 200, resolved as the bound admin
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
    // mTLS client certificate (the client's saved copy) for the daemon's origin.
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

  test("the admin client certificate is the ceremony-issued CN=admin and chains to the daemon CA", async ({
    authDaemon,
  }) => {
    // Sanity-check the material actually used for the authenticated request
    // above: it is the credential the ceremony issued (not a file the daemon
    // wrote), names the admin, and is signed by the daemon's CA.
    const crypto = await import("crypto");
    const [adminPem, caPem] = await Promise.all([
      fsp.readFile(authDaemon.adminCertPath, "utf8"),
      fsp.readFile(authDaemon.caCertPath, "utf8"),
    ]);
    expect(adminPem).toBe(authDaemon.adminCertPem);
    expect(authDaemon.adminCredentialSource).toBe("generated");
    const adminCert = new crypto.X509Certificate(adminPem);
    const caCert = new crypto.X509Certificate(caPem);
    expect(adminCert.subject.toLowerCase()).toContain("cn=admin");
    expect(adminCert.verify(caCert.publicKey)).toBe(true);
  });
});
