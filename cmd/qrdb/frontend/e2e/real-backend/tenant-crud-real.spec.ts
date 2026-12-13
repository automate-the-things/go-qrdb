// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Tenant CRUD real-backend spec — regression coverage for bug #7.
 *
 * Validates that POST /v1/tenants, GET /v1/tenants/list,
 * GET /v1/tenants/{id}, PUT /v1/tenants/{id}, and
 * DELETE /v1/tenants/{id} all behave according to the server contract.
 *
 * Two daemons. A tenant exists only with its first admin bound (SPEC row
 * tenant-first-admin), and tenant onboarding needs a certificate provider, so
 * the create, list, rename, delete and duplicate cases run on
 * `onboardingDaemon` (seal on, "none" strategy) and every create names a
 * first admin. The shared `daemon` runs with the seal off: it has no tenant
 * onboarding and answers every create with 501 (docs/multi-tenancy/api.md),
 * and its one tenant, `system`, refuses an isolation change to barrier with
 * 422 (tenant.ErrBarrierIsolationUnavailable).
 */

import { test, expect } from "./fixtures/daemon.ts";
import { ApiClient } from "./fixtures/api.ts";
import type { TenantInfo, ListTenantsResponse } from "./fixtures/api.ts";
import { firstAdmin } from "./fixtures/first-admin.ts";

/** Returns a test-scoped unique tenant ID to avoid cross-test pollution. */
function tenantId(label: string): string {
  return `e2e-${label}-${Date.now()}`;
}

/** The create response: the tenant, and the first admin onboarding enrolled. */
interface CreatedTenant extends TenantInfo {
  admin: { username: string; cert_pem: string };
}

test.describe("Tenant CRUD (real backend)", () => {
  test("POST /v1/tenants creates a tenant with prefix isolation and its first admin", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("create-prefix");

    const tenant = await api.post<CreatedTenant>("/v1/tenants", {
      id,
      name: "Create Prefix Test",
      isolation_type: "prefix",
      ...firstAdmin(id),
    });

    expect(tenant.id).toBe(id);
    expect(tenant.name).toBe("Create Prefix Test");
    expect(tenant.isolation_type).toBe("prefix");
    expect(tenant.admin.username).toBe(`${id}-admin`);
    expect(tenant.admin.cert_pem).toContain("BEGIN CERTIFICATE");

    // Verify it appears in the list
    const list = await api.get<ListTenantsResponse>("/v1/tenants/list");
    const found = list.tenants.find((t) => t.id === id);
    expect(found).toBeDefined();
    expect(found!.isolation_type).toBe("prefix");

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });

  test("POST /v1/tenants that names no first admin is refused (400), nothing created", async ({
    request,
    onboardingDaemon,
  }) => {
    const id = tenantId("create-no-admin");

    const resp = await request.post(`${onboardingDaemon.adminUrl}/v1/tenants`, {
      data: { id, name: "No Admin", isolation_type: "prefix" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(400);
    expect(await resp.text()).toContain("admin_username");

    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    expect(await api.getStatus(`/v1/tenants/${id}`)).toBe(404);
  });

  test("POST /v1/tenants on a no-seal daemon answers 501 (no tenant onboarding), nothing created", async ({
    request,
    daemon,
  }) => {
    // The shared real-backend daemon runs WITHOUT the seal subsystem, so it
    // has no certificate provider and no tenant onboarding: every create is
    // refused with 501 before any isolation check, a barrier request and a
    // request that names a first admin alike.
    const api = new ApiClient(request, daemon.adminUrl);
    for (const isolation of ["barrier", "prefix"]) {
      const id = tenantId(`no-seal-${isolation}`);
      const resp = await request.post(`${daemon.adminUrl}/v1/tenants`, {
        data: { id, name: "No Seal", isolation_type: isolation, ...firstAdmin(id) },
        headers: { "Content-Type": "application/json" },
      });
      expect(resp.status()).toBe(501);
      expect(await resp.text()).toContain("tenant onboarding");

      // The tenant must NOT have been created.
      expect(await api.getStatus(`/v1/tenants/${id}`)).toBe(404);
    }
  });

  test("GET /v1/tenants/list includes newly created tenant", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("list-check");

    await api.post<CreatedTenant>("/v1/tenants", {
      id,
      name: "List Check",
      isolation_type: "prefix",
      ...firstAdmin(id),
    });

    const list = await api.get<ListTenantsResponse>("/v1/tenants/list");
    expect(list.tenants.some((t) => t.id === id)).toBe(true);
    expect(list.total).toBeGreaterThanOrEqual(1);

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });

  test("PUT /v1/tenants/{id} updates tenant name", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("update-name");

    await api.post<CreatedTenant>("/v1/tenants", {
      id,
      name: "Original Name",
      isolation_type: "prefix",
      ...firstAdmin(id),
    });

    const updated = await api.put<TenantInfo>(`/v1/tenants/${id}`, {
      name: "Updated Name",
    });

    expect(updated.id).toBe(id);
    expect(updated.name).toBe("Updated Name");

    // Confirm via GET
    const fetched = await api.get<TenantInfo>(`/v1/tenants/${id}`);
    expect(fetched.name).toBe("Updated Name");

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });

  test("PUT /v1/tenants/{id} isolation change to barrier fails closed (422) without seal", async ({
    request,
    daemon,
  }) => {
    // A no-seal node creates no tenant (501 above); the tenant it has is
    // `system`. Barrier isolation requires the seal subsystem, so the
    // no-seal tenant service rejects the isolation change with 422
    // (ErrBarrierIsolationUnavailable) and writes nothing.
    const api = new ApiClient(request, daemon.adminUrl);
    const before = await api.get<TenantInfo>("/v1/tenants/system");
    expect(before.isolation_type).toBe("prefix");

    const resp = await request.put(`${daemon.adminUrl}/v1/tenants/system`, {
      data: { isolation_type: "barrier" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(422);
    expect(await resp.text()).toContain("barrier isolation requires the seal subsystem");

    // The tenant must be unchanged.
    const fetched = await api.get<TenantInfo>("/v1/tenants/system");
    expect(fetched.isolation_type).toBe("prefix");
    expect(fetched.updatedAt).toBe(before.updatedAt);
  });

  test("DELETE /v1/tenants/{id} removes the tenant", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("delete-check");

    await api.post<CreatedTenant>("/v1/tenants", {
      id,
      name: "To Delete",
      isolation_type: "prefix",
      ...firstAdmin(id),
    });
    expect(await api.getStatus(`/v1/tenants/${id}`)).toBe(200);

    await api.delete(`/v1/tenants/${id}`);

    // Should now 404
    const status = await api.getStatus(`/v1/tenants/${id}`);
    expect(status).toBe(404);
  });

  test("GET /v1/tenants/{id} returns 404 for unknown tenant", async ({
    request,
    daemon,
  }) => {
    const api = new ApiClient(request, daemon.adminUrl);
    const status = await api.getStatus("/v1/tenants/no-such-tenant-xyz");
    expect(status).toBe(404);
  });

  test("POST /v1/tenants returns 409 on duplicate id", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("dup-check");

    await api.post<CreatedTenant>("/v1/tenants", {
      id,
      name: "First",
      isolation_type: "prefix",
      ...firstAdmin(id),
    });

    const resp = await request.post(`${onboardingDaemon.adminUrl}/v1/tenants`, {
      data: { id, name: "Second", isolation_type: "prefix", ...firstAdmin(id) },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(409);

    // The first tenant is unchanged.
    const fetched = await api.get<TenantInfo>(`/v1/tenants/${id}`);
    expect(fetched.name).toBe("First");

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });
});
