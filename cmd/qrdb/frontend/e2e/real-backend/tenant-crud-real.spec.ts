// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Tenant CRUD real-backend spec — regression coverage for bug #7.
 *
 * Validates that POST /v1/tenants, GET /v1/tenants/list,
 * GET /v1/tenants/{id}, PUT /v1/tenants/{id}, and
 * DELETE /v1/tenants/{id} all behave according to the server contract.
 *
 * A tenant exists only with its first admin bound (row tenant-first-admin):
 * every create names one (admin_username and admin_csr_pem), and it runs on
 * the onboarding daemon, the one with a cluster CA. The shared `daemon` runs
 * without the seal subsystem, so it has no CA and no tenant onboarding: a
 * create there answers 501 and creates nothing (docs/multi-tenancy/api.md).
 */

import { test, expect } from "./fixtures/daemon.ts";
import { ApiClient, firstAdmin } from "./fixtures/api.ts";
import type { TenantInfo, ListTenantsResponse } from "./fixtures/api.ts";

/** Returns a test-scoped unique tenant ID to avoid cross-test pollution. */
function tenantId(label: string): string {
  return `e2e-${label}-${Date.now()}`;
}

/** A create response: the tenant's fields, and the first admin enrolled. */
type CreatedTenant = TenantInfo & { admin: { username: string; cert_pem: string } };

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

  test("POST /v1/tenants naming no first admin is refused (400), nothing created", async ({
    request,
    onboardingDaemon,
  }) => {
    const id = tenantId("create-no-admin");

    const resp = await request.post(`${onboardingDaemon.adminUrl}/v1/tenants`, {
      data: { id, name: "No Admin", isolation_type: "prefix" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(400);

    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    expect(await api.getStatus(`/v1/tenants/${id}`)).toBe(404);
  });

  test("POST /v1/tenants on a node without tenant onboarding answers 501, nothing created", async ({
    request,
    daemon,
  }) => {
    // The shared real-backend daemon runs WITHOUT the seal subsystem: no
    // barrier registry, so no certificate provider and no tenant
    // onboarding. Every create is refused with 501 before any isolation
    // check, barrier isolation included, and even with a first admin named.
    const id = tenantId("create-barrier");

    const resp = await request.post(`${daemon.adminUrl}/v1/tenants`, {
      data: { id, name: "Create Barrier Test", isolation_type: "barrier", ...firstAdmin(id) },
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

    await api.post<TenantInfo>("/v1/tenants", {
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

    await api.post<TenantInfo>("/v1/tenants", {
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
    // No tenant can be created on the no-seal daemon (no onboarding, 501
    // above), but its tenant service still refuses barrier isolation
    // before anything else: 422 (ErrBarrierIsolationUnavailable), and
    // nothing comes to exist.
    const api = new ApiClient(request, daemon.adminUrl);
    const id = tenantId("change-isolation");

    const resp = await request.put(`${daemon.adminUrl}/v1/tenants/${id}`, {
      data: { isolation_type: "barrier" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(422);

    expect(await api.getStatus(`/v1/tenants/${id}`)).toBe(404);
  });

  test("DELETE /v1/tenants/{id} removes the tenant", async ({
    request,
    onboardingDaemon,
  }) => {
    const api = new ApiClient(request, onboardingDaemon.adminUrl);
    const id = tenantId("delete-check");

    await api.post<TenantInfo>("/v1/tenants", {
      id,
      name: "To Delete",
      isolation_type: "prefix",
      ...firstAdmin(id),
    });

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

    await api.post<TenantInfo>("/v1/tenants", {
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

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });
});
