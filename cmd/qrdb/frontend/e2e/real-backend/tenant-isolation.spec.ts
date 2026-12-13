// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Per-tenant isolation spec — regression coverage for bug #12.
 *
 * ARCHITECTURE NOTE (2026-05-31):
 * The server removed X-QRDB-Tenant header support. The request tenant is now
 * derived exclusively from the authenticated mTLS identity (certificate OU
 * field). The header is accepted but silently ignored on all endpoints.
 *
 * What this spec now covers:
 *
 *   1. Header-ignored contract: sending X-QRDB-Tenant does NOT change which
 *      tenant's data is accessed. With --auth-enabled=false the effective
 *      tenant is always the system tenant; a bogus header value does not
 *      produce a 404 or change the result.
 *
 *   2. Unknown-key 404: a GET for a key that was never written returns 404
 *      regardless of what X-QRDB-Tenant value is sent.
 *
 *   3. Tenant admin CRUD is unaffected: an isolation_type change to barrier
 *      on the no-seal daemon's tenant is refused with 422 and changes
 *      nothing. These operations use explicit tenantID URL path params, not
 *      the header.
 *
 * A tenant exists only with its first admin bound (SPEC row
 * tenant-first-admin), and the shared no-seal daemon has no tenant
 * onboarding (POST /v1/tenants answers 501), so a spec that registers a
 * tenant does so on `onboardingDaemon` (seal on, "none" strategy, auth off)
 * with a first admin.
 *
 * TODO — multi-identity isolation (requires per-tenant mTLS certs):
 *   The original spec intent was: identity A (OU=tenantA) sees only tenantA
 *   data; identity B (OU=tenantB) cannot see it. This requires:
 *     - Two self-signed client certs with distinct OU values issued by the
 *       daemon's CA (or a test CA accepted by the daemon).
 *     - The daemon fixture started with --tls-client-auth=require.
 *     - Per-identity APIRequestContext instances (Playwright request.newContext
 *       with clientCertificates option pointing to each cert/key pair).
 *   Neither the current daemon fixture (daemon.ts) nor the auth fixture
 *   (auth-daemon.ts) provisions per-tenant leaf certs. A new fixture must:
 *     (a) start the daemon with auth-enabled=true + tls-client-auth=require,
 *     (b) use the CA written to dataDir to sign two tenant leaf certs,
 *     (c) expose both request contexts to the spec.
 *   Track as: e2e/real-backend/TODO: per-tenant-identity-isolation.spec.ts
 */

import { test, expect } from "./fixtures/daemon.ts";
import { ApiClient } from "./fixtures/api.ts";
import type { TenantInfo } from "./fixtures/api.ts";
import { firstAdmin } from "./fixtures/first-admin.ts";

function uid(label: string): string {
  return `iso-${label}-${Date.now()}`;
}

test.describe("Per-tenant isolation (real backend)", () => {
  /**
   * Confirms that the X-QRDB-Tenant header is silently ignored.
   *
   * With --auth-enabled=false all requests execute as the system tenant.
   * Sending a well-formed tenant ID in X-QRDB-Tenant does NOT scope the
   * request to that tenant — it is a no-op. A key written without the
   * header is readable when the bogus header is present, proving the server
   * derives tenant context from the authenticated identity, not the header.
   */
  test(
    "X-QRDB-Tenant header is silently ignored — tenant is fixed by authenticated identity",
    async ({ request, daemon }) => {
      const k = `iso-header-ignored-${Date.now()}`;
      const value = "system-tenant-value";

      // Write a key via the system tenant (no tenant header).
      const writeResp = await request.put(
        `${daemon.adminUrl}/kv/${encodeURIComponent(k)}`,
        {
          data: value,
          headers: { "Content-Type": "text/plain" },
        },
      );
      expect(writeResp.ok()).toBe(true);

      // Read the same key while sending a bogus X-QRDB-Tenant header.
      // If the header were honoured the server would look in a different
      // tenant's keyspace and return 404. Since the header is ignored the
      // server serves the system-tenant value regardless.
      const readWithHeader = await request.get(
        `${daemon.adminUrl}/kv/${encodeURIComponent(k)}`,
        {
          headers: { "X-QRDB-Tenant": uid("bogus") },
        },
      );
      expect(readWithHeader.ok()).toBe(true);
      expect(await readWithHeader.text()).toBe(value);

      // Cleanup
      await request.delete(`${daemon.adminUrl}/kv/${encodeURIComponent(k)}`);
    },
  );

  /**
   * Confirms that sending X-QRDB-Tenant with a real tenant ID still does not
   * switch the effective tenant: the request continues to execute as the
   * authenticated (system) tenant.
   */
  test(
    "sending X-QRDB-Tenant with a registered tenant ID does not change the effective tenant",
    async ({ request, onboardingDaemon }) => {
      // The tenant is registered, with its first admin, on the daemon that
      // serves tenant onboarding; the KV traffic below goes to that daemon.
      const daemon = onboardingDaemon;
      const api = new ApiClient(request, daemon.adminUrl);
      const tenantId = uid("real");

      // Register a tenant so the ID is valid.
      await api.post<TenantInfo>("/v1/tenants", {
        id: tenantId,
        name: "Real Tenant",
        isolation_type: "prefix",
        ...firstAdmin(tenantId),
      });
      expect(await api.getStatus(`/v1/tenants/${tenantId}`)).toBe(200);

      const k = `iso-real-tenant-${Date.now()}`;
      const value = "written-as-system";

      // Write a key without the header (system tenant).
      const writeResp = await request.put(
        `${daemon.adminUrl}/kv/${encodeURIComponent(k)}`,
        {
          data: value,
          headers: { "Content-Type": "text/plain" },
        },
      );
      expect(writeResp.ok()).toBe(true);

      // Read while presenting the registered tenant ID as the header.
      // The read must succeed and return the system-tenant value because
      // the header is ignored and the effective tenant remains the system
      // tenant.
      const readResp = await request.get(
        `${daemon.adminUrl}/kv/${encodeURIComponent(k)}`,
        {
          headers: { "X-QRDB-Tenant": tenantId },
        },
      );
      expect(readResp.ok()).toBe(true);
      expect(await readResp.text()).toBe(value);

      // Cleanup
      await request.delete(`${daemon.adminUrl}/kv/${encodeURIComponent(k)}`);
      await api.delete(`/v1/tenants/${tenantId}`);
    },
  );

  /**
   * A GET for a key that was never written returns 404 regardless of what
   * X-QRDB-Tenant value is sent. This replaces the original test that
   * expected 404 because of an "unknown tenant" lookup — the new contract
   * is that the header is irrelevant and the 404 comes from the key not
   * existing in the (system) tenant's keyspace.
   */
  test("GET for an unwritten key returns 404 regardless of X-QRDB-Tenant value", async ({
    request,
    daemon,
  }) => {
    const nonExistentKey = `iso-no-such-key-${Date.now()}`;

    // With a bogus tenant header value.
    const withBogus = await request.get(
      `${daemon.adminUrl}/kv/${encodeURIComponent(nonExistentKey)}`,
      {
        headers: { "X-QRDB-Tenant": "no-such-tenant-" + Date.now() },
      },
    );
    expect(withBogus.status()).toBe(404);

    // Without any tenant header — same key, same 404.
    const withoutHeader = await request.get(
      `${daemon.adminUrl}/kv/${encodeURIComponent(nonExistentKey)}`,
    );
    expect(withoutHeader.status()).toBe(404);
  });

  /**
   * PUT isolation_type to barrier on a no-seal daemon returns 422.
   *
   * The "has-data → 409" path is left as a TODO pending per-identity mTLS
   * harness support (see the TODO below).
   */
  test(
    "PUT isolation_type to barrier on the no-seal daemon's tenant fails closed (422)",
    async ({ request, daemon }) => {
      // A no-seal daemon creates no tenant (POST /v1/tenants answers 501:
      // no tenant onboarding); the tenant it has is `system`. Barrier
      // isolation requires the seal subsystem, and barrier isolation is
      // fail-closed: the change is rejected with 422
      // (ErrBarrierIsolationUnavailable) and nothing is written.
      const api = new ApiClient(request, daemon.adminUrl);
      const before = await api.get<TenantInfo>("/v1/tenants/system");
      expect(before.isolation_type).toBe("prefix");

      const resp = await request.put(`${daemon.adminUrl}/v1/tenants/system`, {
        data: { isolation_type: "barrier" },
        headers: { "Content-Type": "application/json" },
      });
      expect(resp.status()).toBe(422);

      // The tenant must be unchanged.
      const fetched = await api.get<TenantInfo>("/v1/tenants/system");
      expect(fetched.isolation_type).toBe("prefix");
      expect(fetched.updatedAt).toBe(before.updatedAt);
    },
  );

  /**
   * TODO — "PUT isolation_type on tenant with data returns 409"
   *
   * Original intent: write a key into an isolated tenant's keyspace, then
   * attempt to change its isolation_type and expect 409.
   *
   * Why it cannot be implemented with the current harness:
   *   The daemon runs with --auth-enabled=false --tls-client-auth=none, so
   *   every request's effective tenant is the system tenant. A KV write
   *   (with or without X-QRDB-Tenant) goes into the system tenant's
   *   keyspace, not the named tenant's isolated keyspace. The isolation guard
   *   that triggers 409 checks the named tenant's own storage, which remains
   *   empty regardless of what the system tenant has written.
   *
   * Required to implement:
   *   1. A daemon fixture started with --auth-enabled=true
   *      --tls-client-auth=require.
   *   2. A leaf client cert issued under the daemon's CA with OU=<tenantId>
   *      so the server maps the mTLS identity to that tenant.
   *   3. A Playwright APIRequestContext created with clientCertificates
   *      pointing to that cert+key, used to write a key into the tenant's
   *      keyspace.
   *   4. The standard (admin) request context to attempt the isolation_type
   *      change and assert 409.
   */
});
