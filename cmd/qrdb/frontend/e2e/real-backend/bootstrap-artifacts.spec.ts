// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * bootstrap-artifacts.spec.ts
 *
 * Validates the first-boot artifacts of an auth-enabled node.
 *
 * An auth-enabled node always runs the seal (docs/firstboot/user.md: "Auth
 * requires the seal subsystem"), so it waits sealed for `qrdb init`; the
 * authDaemon fixture runs that ceremony before every test here.
 *
 * Checks:
 *   - node-cert.pem, node-key.pem and ca.pem exist with mode 0600 (written by
 *     the daemon itself)
 *   - the daemon writes no admin credential into its data directory: the
 *     bootstrap admin's certificate is issued and bound through the
 *     `qrdb init` ceremony (docs/12-configuration.md, auth notes)
 *   - the ceremony-issued admin certificate is valid X.509, CN=admin, signed
 *     by the daemon CA, and its private key matches it
 *   - GET /users/list shows the bootstrapped admin to the admin identity
 *   - GET /v1/barrier/status reports the barrier the ceremony brought up
 *
 * X.509 parsing uses Node.js built-in crypto.X509Certificate (Node >= 17).
 */

import { test, expect } from "./fixtures/auth-daemon.ts";
import { promises as fsp, existsSync } from "fs";
import { join } from "path";
import crypto from "crypto";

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

  test("the daemon writes no admin credential; the ceremony issues it", async ({
    authDaemon,
  }) => {
    // The daemon never auto-generates the admin credential (the old
    // admin-cert.pem/admin-key.pem in the data directory are gone).
    expect(existsSync(join(authDaemon.dataDir, "admin-cert.pem"))).toBe(false);
    expect(existsSync(join(authDaemon.dataDir, "admin-key.pem"))).toBe(false);

    // The ceremony's generate path issued it and returned the key once.
    expect(authDaemon.adminCredentialSource).toBe("generated");
    const pem = await fsp.readFile(authDaemon.adminCertPath, "utf8");
    expect(pem).toContain("-----BEGIN CERTIFICATE-----");
  });

  test("the ceremony-issued admin key matches the issued certificate", async ({
    authDaemon,
  }) => {
    const [certPem, keyPem] = await Promise.all([
      fsp.readFile(authDaemon.adminCertPath, "utf8"),
      fsp.readFile(authDaemon.adminKeyPath, "utf8"),
    ]);
    const cert = new crypto.X509Certificate(certPem);
    const key = crypto.createPrivateKey(keyPem);
    expect(cert.checkPrivateKey(key)).toBe(true);
  });

  test("the ceremony-issued admin certificate is CN=admin, signed by the daemon CA", async ({
    authDaemon,
  }) => {
    const caPem = await fsp.readFile(authDaemon.caCertPath, "utf8");
    const adminCertPem = await fsp.readFile(authDaemon.adminCertPath, "utf8");

    // Parse both certs.
    const caCert = new crypto.X509Certificate(caPem);
    const adminCert = new crypto.X509Certificate(adminCertPem);

    // Admin cert must not be self-signed — issuer must match CA subject.
    expect(adminCert.issuer).toBe(caCert.subject);

    // Admin cert must be verifiable against the CA.
    expect(adminCert.verify(caCert.publicKey)).toBe(true);

    // Subject must reference "admin" (CN or common name in subject).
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

  test("GET /users/list: 401 anonymously, the active bootstrapped admin for the admin identity", async ({
    request,
    playwright,
    authDaemon,
  }) => {
    const anon = await request.get(`${authDaemon.adminUrl}/users/list`);
    expect(anon.status()).toBe(401);

    const admin = await playwright.request.newContext({
      ignoreHTTPSErrors: true,
      clientCertificates: [
        { origin: authDaemon.adminUrl, certPath: authDaemon.adminCertPath, keyPath: authDaemon.adminKeyPath },
      ],
    });
    try {
      const resp = await admin.get(`${authDaemon.adminUrl}/users/list`);
      expect(resp.status()).toBe(200);
      const body = (await resp.json()) as {
        users: { username: string; tenant_id: string; lifecycle: string; cert_bindings?: unknown[] }[];
      };
      const adminUser = body.users.find((u) => u.username === "admin");
      expect(adminUser).toBeDefined();
      expect(adminUser?.tenant_id).toBe("system");
      expect(adminUser?.lifecycle).toBe("active");
      // The ceremony bound the issued certificate to the admin account.
      expect(adminUser?.cert_bindings?.length ?? 0).toBeGreaterThan(0);
    } finally {
      await admin.dispose();
    }
  });

  test("GET /v1/barrier/status: 401 anonymously, the ceremony's unsealed barrier for the admin", async ({
    request,
    playwright,
    authDaemon,
  }) => {
    // Auth requires the seal: an auth-enabled node always has a barrier,
    // brought up here by the ceremony with --barrier-strategy none.
    const anon = await request.get(`${authDaemon.adminUrl}/v1/barrier/status`);
    expect(anon.status()).toBe(401);

    const admin = await playwright.request.newContext({
      ignoreHTTPSErrors: true,
      clientCertificates: [
        { origin: authDaemon.adminUrl, certPath: authDaemon.adminCertPath, keyPath: authDaemon.adminKeyPath },
      ],
    });
    try {
      const resp = await admin.get(`${authDaemon.adminUrl}/v1/barrier/status`);
      expect(resp.status()).toBe(200);
      expect(await resp.json()).toMatchObject({ initialized: true, sealed: false, strategy: "none" });
    } finally {
      await admin.dispose();
    }
  });
});
