// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * bootstrap-artifacts.spec.ts
 *
 * Validates the first-boot artifacts of an auth-enabled node.
 *
 * An auth-enabled node requires the seal subsystem (docs/firstboot/user.md)
 * and waits sealed for `qrdb init`; the authDaemon fixture runs that ceremony
 * before waiting for /health. Checks:
 *   - node-cert.pem, node-key.pem and ca.pem exist with mode 0600; the daemon
 *     writes them (cmd/qrdbd/tls.go)
 *   - the daemon writes no admin-cert.pem / admin-key.pem: the bootstrap
 *     admin's certificate is issued and bound through the `qrdb init`
 *     ceremony (docs/12-configuration.md), which returns it to the caller
 *   - the ceremony-issued admin certificate is X.509 CN=admin, chains to
 *     ca.pem, and its key matches it
 *   - GET /users/list shows the bound admin (401 without a client cert)
 *   - GET /v1/barrier/status reports the system barrier the ceremony
 *     initialized: unsealed, strategy "none" (the default), auth-gated
 *
 * X.509 parsing uses Node.js built-in crypto.X509Certificate (Node >= 17).
 */

import { test, expect, type AuthDaemonInfo } from "./fixtures/auth-daemon.ts";
import { request as playwrightRequest, type APIRequestContext } from "@playwright/test";
import { existsSync, promises as fsp } from "fs";
import { join } from "path";
import crypto from "crypto";

/** A request context presenting the ceremony-issued admin mTLS credential. */
async function adminContext(d: AuthDaemonInfo): Promise<APIRequestContext> {
  return playwrightRequest.newContext({
    ignoreHTTPSErrors: true,
    clientCertificates: [
      { origin: d.adminUrl, cert: Buffer.from(d.adminCertPem), key: Buffer.from(d.adminKeyPem) },
    ],
  });
}

test.describe("Bootstrap artifacts (first-start)", () => {
  test("node-cert.pem exists with mode 0600", async ({ authDaemon }) => {
    const stat = await fsp.stat(authDaemon.nodeCertPath);
    // On Linux, mode & 0o777 strips the file type bits leaving permissions.
    const mode = stat.mode & 0o777;
    expect(mode).toBe(0o600);
  });

  test("node-key.pem exists with mode 0600", async ({ authDaemon }) => {
    const stat = await fsp.stat(authDaemon.nodeKeyPath);
    const mode = stat.mode & 0o777;
    expect(mode).toBe(0o600);
  });

  test("ca.pem exists with mode 0600 and is valid PEM", async ({
    authDaemon,
  }) => {
    const stat = await fsp.stat(authDaemon.caCertPath);
    const mode = stat.mode & 0o777;
    expect(mode).toBe(0o600);

    const pem = await fsp.readFile(authDaemon.caCertPath, "utf8");
    expect(pem).toContain("-----BEGIN CERTIFICATE-----");
    // Must be parseable as X.509.
    const cert = new crypto.X509Certificate(pem);
    expect(cert.subject).toBeTruthy();
    // CA cert must be self-signed (issuer === subject for a root CA).
    expect(cert.issuer).toBe(cert.subject);
  });

  test("the daemon writes no admin-cert.pem: the ceremony issues the admin credential", async ({
    authDaemon,
  }) => {
    // docs/12-configuration.md: the bootstrap admin's certificate is issued
    // and bound through the `qrdb init` ceremony rather than auto-generated
    // by the daemon itself.
    expect(existsSync(join(authDaemon.dataDir, "admin-cert.pem"))).toBe(false);
    expect(existsSync(join(authDaemon.dataDir, "admin-key.pem"))).toBe(false);

    expect(authDaemon.adminCredentialSource).toBe("generated");
    expect(authDaemon.adminCertPem).toContain("-----BEGIN CERTIFICATE-----");
    expect(authDaemon.adminKeyPem).toContain("PRIVATE KEY-----");
  });

  test("the ceremony-issued admin key matches the admin certificate", async ({
    authDaemon,
  }) => {
    const adminCert = new crypto.X509Certificate(authDaemon.adminCertPem);
    const key = crypto.createPrivateKey(authDaemon.adminKeyPem);
    expect(adminCert.checkPrivateKey(key)).toBe(true);
  });

  test("the ceremony-issued admin certificate is CN=admin, signed by the daemon CA", async ({
    authDaemon,
  }) => {
    const caPem = await fsp.readFile(authDaemon.caCertPath, "utf8");
    const caCert = new crypto.X509Certificate(caPem);
    const adminCert = new crypto.X509Certificate(authDaemon.adminCertPem);

    // Admin cert must not be self-signed: issuer must match the CA subject.
    expect(adminCert.issuer).toBe(caCert.subject);
    // Admin cert must be verifiable against the CA in the data directory.
    expect(adminCert.verify(caCert.publicKey)).toBe(true);
    // Subject must name the bootstrap admin.
    expect(adminCert.subject.toLowerCase()).toContain("cn=admin");
  });

  test("node-cert.pem is valid X.509 signed by the same CA", async ({
    authDaemon,
  }) => {
    const caPem = await fsp.readFile(authDaemon.caCertPath, "utf8");
    const nodeCertPem = await fsp.readFile(authDaemon.nodeCertPath, "utf8");

    const caCert = new crypto.X509Certificate(caPem);
    const nodeCert = new crypto.X509Certificate(nodeCertPem);

    expect(nodeCert.issuer).toBe(caCert.subject);
    expect(nodeCert.verify(caCert.publicKey)).toBe(true);
  });

  test("GET /users/list returns the ceremony-bound admin (401 without a client cert)", async ({
    request,
    authDaemon,
  }) => {
    const anon = await request.get(`${authDaemon.adminUrl}/users/list`);
    expect(anon.status()).toBe(401);

    const ctx = await adminContext(authDaemon);
    try {
      const resp = await ctx.get(`${authDaemon.adminUrl}/users/list`);
      expect(resp.status()).toBe(200);
      const body = (await resp.json()) as {
        users: { username: string; tenant_id: string; role_ids?: string[]; lifecycle: string }[];
      };
      const admin = body.users.find((u) => u.username === "admin");
      expect(admin).toBeDefined();
      expect(admin?.tenant_id).toBe("system");
      expect(admin?.lifecycle).toBe("active");
      expect(admin?.role_ids?.length ?? 0).toBeGreaterThan(0);
    } finally {
      await ctx.dispose();
    }
  });

  test("GET /v1/barrier/status reports the initialized system barrier (auth-gated)", async ({
    request,
    authDaemon,
  }) => {
    // Auth requires the seal (docs/firstboot/user.md): the ceremony brought
    // the system barrier up with the default "none" strategy, so it is
    // initialized and unsealed. The route is auth-gated once the node runs.
    const anon = await request.get(`${authDaemon.adminUrl}/v1/barrier/status`);
    expect(anon.status()).toBe(401);

    const ctx = await adminContext(authDaemon);
    try {
      const resp = await ctx.get(`${authDaemon.adminUrl}/v1/barrier/status`);
      expect(resp.status()).toBe(200);
      const body = (await resp.json()) as { initialized: boolean; sealed: boolean; strategy: string };
      expect(body.initialized).toBe(true);
      expect(body.sealed).toBe(false);
      expect(body.strategy).toBe("none");
    } finally {
      await ctx.dispose();
    }
  });
});
