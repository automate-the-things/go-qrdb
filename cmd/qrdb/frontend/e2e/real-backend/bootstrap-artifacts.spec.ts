// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * bootstrap-artifacts.spec.ts
 *
 * Validates what first boot of an auth-enabled daemon leaves behind.
 *
 * An auth-enabled node requires the seal subsystem and waits sealed for
 * `qrdb init` (docs/firstboot/user.md); the authDaemon fixture runs that
 * ceremony with an admin CSR before waiting for /health. Checks:
 *   - node-cert.pem, node-key.pem and ca.pem are written by the daemon with
 *     mode 0600 (cmd/qrdbd/tls.go, pkg/clustertls)
 *   - the daemon writes no admin-cert.pem / admin-key.pem: the bootstrap
 *     admin's certificate is issued and bound through the ceremony
 *     (docs/12-configuration.md, auth.enabled)
 *   - the ceremony-issued admin certificate is CN=admin, signed by ca.pem,
 *     over the key of the CSR the ceremony was given
 *   - GET /users/list, as that admin, shows the admin with the built-in
 *     admin and owner roles
 *   - GET /v1/barrier/status: sealed and uninitialized before the ceremony,
 *     initialized and unsealed after it, and auth-gated once serving
 *
 * X.509 parsing uses Node.js built-in crypto.X509Certificate (Node >= 17).
 */

import { test, expect } from "./fixtures/auth-daemon.ts";
import { daemonRequest, type BarrierStatus } from "./fixtures/firstboot.ts";
import { promises as fsp } from "fs";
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

  test("the daemon writes no admin certificate or key into the data directory", async ({
    authDaemon,
  }) => {
    // The admin credential travels through the ceremony and the replicated
    // store, not a file on one node's disk (docs/firstboot/user.md).
    for (const name of ["admin-cert.pem", "admin-key.pem"]) {
      await expect(fsp.stat(join(authDaemon.dataDir, name)), `${name} in the data dir`).rejects.toThrow(/ENOENT/);
    }
    expect(authDaemon.adminCertPath.startsWith(authDaemon.dataDir)).toBe(false);
  });

  test("the ceremony issues the admin certificate from the admin CSR", async ({
    authDaemon,
  }) => {
    const { ceremony, adminCsrPem } = authDaemon.firstBoot;
    expect(ceremony.admin_credential_source).toBe("csr");
    expect(ceremony.state).toBe("operational");

    // The certificate is over the CSR's own key: the private key never left
    // the test. Compare the certificate's SPKI with the key's.
    const adminCert = new crypto.X509Certificate(authDaemon.admin.certPem);
    const keySpki = crypto
      .createPublicKey(crypto.createPrivateKey(authDaemon.admin.keyPem))
      .export({ type: "spki", format: "der" });
    expect(adminCert.publicKey.export({ type: "spki", format: "der" }).equals(keySpki)).toBe(true);
    expect(adminCsrPem).toContain("-----BEGIN CERTIFICATE REQUEST-----");

    // The fixture keeps the credential owner-only.
    for (const p of [authDaemon.adminCertPath, authDaemon.adminKeyPath]) {
      expect((await fsp.stat(p)).mode & 0o777).toBe(0o600);
    }
  });

  test("the ceremony-issued admin certificate is X.509 signed by ca.pem", async ({
    authDaemon,
  }) => {
    const caPem = await fsp.readFile(authDaemon.caCertPath, "utf8");
    const caCert = new crypto.X509Certificate(caPem);
    const adminCert = new crypto.X509Certificate(authDaemon.admin.certPem);

    // The CA the ceremony reports is the CA in the data directory.
    expect(new crypto.X509Certificate(authDaemon.firstBoot.ceremony.ca_cert_pem).fingerprint256).toBe(
      caCert.fingerprint256,
    );

    // Admin cert must not be self-signed — issuer must match CA subject.
    expect(adminCert.issuer).toBe(caCert.subject);
    expect(adminCert.verify(caCert.publicKey)).toBe(true);

    // Signed as CN=admin, OU=[system, administrator] (docs/firstboot/user.md).
    expect(adminCert.subject).toContain("CN=admin");
    expect(adminCert.subject).toContain("OU=system");
    expect(adminCert.subject).toContain("OU=administrator");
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

  test("GET /users/list as the admin returns the admin user with the admin and owner roles", async ({
    authDaemon,
  }) => {
    const users = await daemonRequest(authDaemon.adminUrl, "GET", "/users/list", undefined, authDaemon.admin);
    expect(users.status, users.text).toBe(200);
    const body = users.json as {
      users: { username: string; tenant_id: string; role_ids: string[]; lifecycle: string }[];
    };
    const admin = body.users.find((u) => u.username === "admin");
    expect(admin).toBeDefined();
    expect(admin?.tenant_id).toBe("system");
    expect(admin?.lifecycle).toBe("active");

    const roles = await daemonRequest(authDaemon.adminUrl, "GET", "/roles/list", undefined, authDaemon.admin);
    expect(roles.status, roles.text).toBe(200);
    const byName = new Map(
      (roles.json as { roles: { id: string; name: string }[] }).roles.map((r) => [r.name, r.id]),
    );
    // The bootstrap admin holds the built-in admin role and the
    // all-permission owner role (standard separation-of-duties posture).
    expect(admin?.role_ids).toContain(byName.get("admin"));
    expect(admin?.role_ids).toContain(byName.get("owner"));
  });

  test("GET /v1/barrier/status: sealed before the ceremony, unsealed after it", async ({
    authDaemon,
  }) => {
    // Auth requires the seal, so a fresh auth-enabled node is sealed and
    // uninitialized until `qrdb init` (docs/firstboot/user.md).
    const before = authDaemon.firstBoot.preInitBarrier;
    expect(before.sealed).toBe(true);
    expect(before.initialized).toBe(false);

    // Once serving, the barrier status is auth-gated...
    const anon = await daemonRequest(authDaemon.adminUrl, "GET", "/v1/barrier/status");
    expect(anon.status).toBe(401);

    // ...and the admin sees the barrier the ceremony initialized and
    // unsealed, with the default "none" strategy.
    const after = await daemonRequest(authDaemon.adminUrl, "GET", "/v1/barrier/status", undefined, authDaemon.admin);
    expect(after.status, after.text).toBe(200);
    const status = after.json as BarrierStatus;
    expect(status.initialized).toBe(true);
    expect(status.sealed).toBe(false);
    expect(status.strategy).toBe("none");
  });
});
