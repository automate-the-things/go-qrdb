// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Tenant CRUD real-backend spec — regression coverage for bug #7.
 *
 * Validates that POST /v1/tenants, GET /v1/tenants/list,
 * GET /v1/tenants/{id}, PUT /v1/tenants/{id}, and
 * DELETE /v1/tenants/{id} all behave according to the server contract.
 *
 * Two nodes (go-qrdb#2108):
 *   - `onboardingDaemon` serves tenant onboarding. A tenant exists only with
 *     its first admin bound (SPEC row tenant-first-admin), so every create
 *     there names one: `admin_username` and `admin_csr_pem`.
 *   - `daemon`, the shared seal-less node, has no tenant onboarding: create
 *     answers 501 there (docs/multi-tenancy/api.md), and the only tenant it
 *     has is the system tenant.
 */

import { test, expect, firstAdmin } from "./fixtures/onboarding-daemon.ts";
import { ApiClient } from "./fixtures/api.ts";
import type { TenantInfo, ListTenantsResponse } from "./fixtures/api.ts";

/** Returns a test-scoped unique tenant ID to avoid cross-test pollution. */
function tenantId(label: string): string {
  return `e2e-${label}-${Date.now()}`;
}

/** A create body for tenant id that names its first admin. */
function createBody(id: string, name: string, isolation_type = "prefix"): Record<string, string> {
  return { id, name, isolation_type, ...firstAdmin(`${id}-admin`) };
}

test.describe("Tenant CRUD (real backend)", () => {
  test("POST /v1/tenants creates a tenant with prefix isolation", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("create-prefix");

    const tenant = await api.post<TenantInfo>("/v1/tenants", createBody(id, "Create Prefix Test"));

    expect(tenant.id).toBe(id);
    expect(tenant.name).toBe("Create Prefix Test");
    expect(tenant.isolation_type).toBe("prefix");

    // Verify it appears in the list
    const list = await api.get<ListTenantsResponse>("/v1/tenants/list");
    const found = list.tenants.find((t) => t.id === id);
    expect(found).toBeDefined();
    expect(found!.isolation_type).toBe("prefix");

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });

  test("POST /v1/tenants naming no first admin is refused (400), nothing created", async ({
    request,
    onboardingDaemon,
  }) => {
    // Row tenant-first-admin: a path that names no first admin is refused
    // with a typed error, and creates nothing.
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

  test("POST /v1/tenants with barrier isolation fails closed (501) on a seal-less node", async ({
    request,
    daemon,
  }) => {
    // The shared real-backend daemon runs WITHOUT the seal subsystem, so it
    // has no cluster CA and no tenant onboarding: every create, a barrier
    // one included, answers 501 before any isolation check, rather than
    // provisioning an unencrypted "barrier" tenant.
    const id = tenantId("create-barrier");

    const resp = await request.post(`${daemon.adminUrl}/v1/tenants`, {
      data: createBody(id, "Create Barrier Test", "barrier"),
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(501);

    // The tenant must NOT have been created.
    const api = new ApiClient(request, daemon.adminUrl);
    const status = await api.getStatus(`/v1/tenants/${id}`);
    expect(status).toBe(404);
  });

  test("GET /v1/tenants/list includes newly created tenant", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("list-check");

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "List Check"));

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

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "Original Name"));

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
    // A seal-less node creates no tenant (create answers 501), so the change
    // is made on the one tenant it has: the system tenant. Barrier isolation
    // requires the seal subsystem, and the change is rejected with 422
    // (ErrBarrierIsolationUnavailable).
    const api = new ApiClient(request, daemon.adminUrl);

    const resp = await request.put(`${daemon.adminUrl}/v1/tenants/system`, {
      data: { isolation_type: "barrier" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(422);

    // The tenant must be unchanged.
    const fetched = await api.get<TenantInfo>("/v1/tenants/system");
    expect(fetched.isolation_type).toBe("prefix");
  });

  test("DELETE /v1/tenants/{id} removes the tenant", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("delete-check");

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "To Delete"));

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

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "First"));

    const resp = await request.post(`${onboardingDaemon.adminUrl}/v1/tenants`, {
      data: createBody(id, "Second"),
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(409);

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });
});
