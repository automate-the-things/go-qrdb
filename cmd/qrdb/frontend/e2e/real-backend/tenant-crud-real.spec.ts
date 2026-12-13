// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Tenant CRUD real-backend spec — regression coverage for bug #7.
 *
 * Validates that POST /v1/tenants, GET /v1/tenants/list,
 * GET /v1/tenants/{id}, PUT /v1/tenants/{id}, and
 * DELETE /v1/tenants/{id} all behave according to the server contract
 * (docs/multi-tenancy/api.md).
 *
 * A tenant is created with its first admin or not at all (row
 * tenant-first-admin), and enrolling that admin needs the cluster CA, which a
 * node with the seal subsystem off does not have. So the CRUD cases run on
 * the `onboardingDaemon` (seal on with the "none" strategy, ceremony run, no
 * volume pool) and name a first admin; the shared `daemon` (seal off) shows
 * the 501 it answers every create with (go-qrdb#2108).
 */

import { test, expect, firstAdmin } from "./fixtures/daemon.ts";
import { ApiClient } from "./fixtures/api.ts";
import type { TenantInfo, ListTenantsResponse } from "./fixtures/api.ts";

/** Returns a test-scoped unique tenant ID to avoid cross-test pollution. */
function tenantId(label: string): string {
  return `e2e-${label}-${Date.now()}`;
}

/** A create body for tenant id with name and isolation, naming its first admin. */
function createBody(id: string, name: string, isolation?: string): Record<string, unknown> {
  return {
    id,
    name,
    ...(isolation !== undefined ? { isolation_type: isolation } : {}),
    ...firstAdmin(`${id}-admin`),
  };
}

test.describe("Tenant CRUD (real backend)", () => {
  test("POST /v1/tenants creates a tenant with prefix isolation", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("create-prefix");

    const tenant = await api.post<TenantInfo & { admin?: { username?: string } }>(
      "/v1/tenants",
      createBody(id, "Create Prefix Test", "prefix"),
    );

    expect(tenant.id).toBe(id);
    expect(tenant.name).toBe("Create Prefix Test");
    expect(tenant.isolation_type).toBe("prefix");
    expect(tenant.admin?.username).toBe(`${id}-admin`);

    // Verify it appears in the list
    const list = await api.get<ListTenantsResponse>("/v1/tenants/list");
    const found = list.tenants.find((t) => t.id === id);
    expect(found).toBeDefined();
    expect(found!.isolation_type).toBe("prefix");

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });

  test("POST /v1/tenants without a first admin is refused (400), nothing created", async ({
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

  test("POST /v1/tenants on a node with the seal subsystem off is 501, nothing created", async ({
    request,
    daemon,
  }) => {
    // The shared real-backend daemon runs WITHOUT the seal subsystem, so it
    // has no cluster CA to enroll a first admin and no tenant onboarding:
    // every create is 501, before any isolation check
    // (docs/multi-tenancy/api.md, "Tenant onboarding not configured").
    const api = new ApiClient(request, daemon.adminUrl);
    for (const isolation of ["barrier", "prefix"]) {
      const id = tenantId(`create-noseal-${isolation}`);
      const resp = await request.post(`${daemon.adminUrl}/v1/tenants`, {
        data: createBody(id, "No Seal", isolation),
        headers: { "Content-Type": "application/json" },
      });
      expect(resp.status()).toBe(501);
      expect(await resp.text()).toContain("tenant onboarding");

      // The tenant must NOT have been created.
      expect(await api.getStatus(`/v1/tenants/${id}`)).toBe(404);
    }
  });

  test("POST /v1/tenants with barrier isolation fails closed (422) without a volume pool", async ({
    request,
    onboardingDaemon,
  }) => {
    // Barrier isolation is strictly opt-in and fail-closed: a node that
    // cannot register the tenant's barrier (no storage.volume_pools) rejects
    // the create with 422 (seal.ErrPoolNotConfigured) rather than
    // provisioning a "barrier" tenant with no barrier.
    const id = tenantId("create-barrier");

    const resp = await request.post(`${onboardingDaemon.adminUrl}/v1/tenants`, {
      data: createBody(id, "Create Barrier Test", "barrier"),
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(422);

    // The tenant must NOT have been created.
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    expect(await api.getStatus(`/v1/tenants/${id}`)).toBe(404);
  });

  test("GET /v1/tenants/list includes newly created tenant", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("list-check");

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "List Check", "prefix"));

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

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "Original Name", "prefix"));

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

  test("PUT /v1/tenants/{id} isolation change to barrier fails closed (422) without a volume pool", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("change-isolation");

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "Isolation Change", "prefix"));

    // A barrier needs a volume pool to be registered in; the onboarding
    // daemon has none, so the change is rejected with 422
    // (seal.ErrPoolNotConfigured), as the barrier create is.
    const resp = await request.put(`${onboardingDaemon.adminUrl}/v1/tenants/${id}`, {
      data: { isolation_type: "barrier" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(422);

    // The tenant must be unchanged.
    const fetched = await api.get<TenantInfo>(`/v1/tenants/${id}`);
    expect(fetched.isolation_type).toBe("prefix");

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });

  test("PUT /v1/tenants/{id} isolation change to barrier fails closed (422) without seal", async ({
    request,
    daemon,
  }) => {
    // The seal-off daemon's only tenant is `system`. Barrier isolation
    // requires the seal subsystem, so the change is rejected with 422
    // (tenant.ErrBarrierIsolationUnavailable) and the tenant is unchanged.
    const api = new ApiClient(request, daemon.adminUrl);
    const resp = await request.put(`${daemon.adminUrl}/v1/tenants/system`, {
      data: { isolation_type: "barrier" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(422);

    const fetched = await api.get<TenantInfo>("/v1/tenants/system");
    expect(fetched.isolation_type).toBe("prefix");
  });

  test("DELETE /v1/tenants/{id} removes the tenant", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("delete-check");

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "To Delete", "prefix"));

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

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "First", "prefix"));

    const resp = await request.post(`${onboardingDaemon.adminUrl}/v1/tenants`, {
      data: createBody(id, "Second", "prefix"),
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(409);

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });
});
