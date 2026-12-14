// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Tenant CRUD real-backend spec — regression coverage for bug #7.
 *
 * Validates that POST /v1/tenants, GET /v1/tenants/list,
 * GET /v1/tenants/{id}, PUT /v1/tenants/{id}, and
 * DELETE /v1/tenants/{id} all behave according to the server contract.
 *
 * A tenant is created with its first admin bound, or not at all (SPEC row
 * tenant-first-admin), and only a node with a cluster CA onboards one. So
 * every create here runs on `tenantDaemon` (seal on, ceremony run) with
 * `admin_username` and `admin_csr_pem` in the body. The seal-off `daemon`
 * has no tenant onboarding: its create answers 501 and its isolation change
 * to barrier answers 422 (docs/multi-tenancy/api.md, "Status and error
 * mapping"); those refusals are checked on it.
 */

import { test, expect, firstAdmin } from "./fixtures/daemon.ts";
import { ApiClient } from "./fixtures/api.ts";
import type { TenantInfo, ListTenantsResponse } from "./fixtures/api.ts";

/** Returns a test-scoped unique tenant ID to avoid cross-test pollution. */
function tenantId(label: string): string {
  return `e2e-${label}-${Date.now()}`;
}

/** A create body for a prefix tenant with its first admin. */
function createBody(id: string, name: string): Record<string, unknown> {
  return { id, name, isolation_type: "prefix", ...firstAdmin(`${id}-admin`) };
}

test.describe("Tenant CRUD (real backend)", () => {
  test("POST /v1/tenants creates a tenant with prefix isolation", async ({
    request,
    tenantDaemon,
  }) => {
    const api = new ApiClient(request, tenantDaemon.adminUrl);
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

  test("POST /v1/tenants without a first admin is refused (400) and creates nothing", async ({
    request,
    tenantDaemon,
  }) => {
    const id = tenantId("create-no-admin");

    const resp = await request.post(`${tenantDaemon.adminUrl}/v1/tenants`, {
      data: { id, name: "No Admin", isolation_type: "prefix" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(400);

    const api = new ApiClient(request, tenantDaemon.adminUrl);
    expect(await api.getStatus(`/v1/tenants/${id}`)).toBe(404);
  });

  test("POST /v1/tenants with barrier isolation on a seal-off node answers 501 and creates nothing", async ({
    request,
    daemon,
  }) => {
    // The shared real-backend daemon runs WITHOUT the seal subsystem, so it
    // has no cluster CA and no tenant onboarding: every create, barrier or
    // not, is refused with 501 before any isolation check.
    const id = tenantId("create-barrier");

    const resp = await request.post(`${daemon.adminUrl}/v1/tenants`, {
      data: { id, name: "Create Barrier Test", isolation_type: "barrier", ...firstAdmin(`${id}-admin`) },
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
    tenantDaemon,
  }) => {
    const api = new ApiClient(request, tenantDaemon.adminUrl);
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
    tenantDaemon,
  }) => {
    const api = new ApiClient(request, tenantDaemon.adminUrl);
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

  test("PUT /v1/tenants/{id} isolation change to barrier on a seal-off node fails closed (422)", async ({
    request,
    daemon,
  }) => {
    // No tenant can be created on the seal-off daemon (create answers 501),
    // so the change is sent for an id it does not hold. Barrier isolation
    // needs the seal subsystem, and the seal-off tenant service refuses the
    // change with 422 (ErrBarrierIsolationUnavailable) before it looks the
    // tenant up: the refusal does not depend on the tenant existing.
    const api = new ApiClient(request, daemon.adminUrl);
    const id = tenantId("change-isolation");

    const resp = await request.put(`${daemon.adminUrl}/v1/tenants/${id}`, {
      data: { isolation_type: "barrier" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(422);

    // The refusal wrote nothing.
    expect(await api.getStatus(`/v1/tenants/${id}`)).toBe(404);
  });

  test("PUT /v1/tenants/{id} isolation change to barrier on a node with no volume pool fails closed (422)", async ({
    request,
    tenantDaemon,
  }) => {
    // The onboarding daemon runs the seal but configures no
    // storage.volume_pools, so no tenant barrier can be registered there.
    // An isolation change to barrier is refused with 422
    // (seal.ErrPoolNotConfigured) and the tenant keeps prefix isolation.
    const api = new ApiClient(request, tenantDaemon.adminUrl);
    const id = tenantId("change-isolation-pool");

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "Isolation Pool"));

    const resp = await request.put(`${tenantDaemon.adminUrl}/v1/tenants/${id}`, {
      data: { isolation_type: "barrier" },
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(422);

    const fetched = await api.get<TenantInfo>(`/v1/tenants/${id}`);
    expect(fetched.isolation_type).toBe("prefix");

    // Unchanged, so still deletable.
    await api.delete(`/v1/tenants/${id}`);
    expect(await api.getStatus(`/v1/tenants/${id}`)).toBe(404);
  });

  test("DELETE /v1/tenants/{id} removes the tenant", async ({
    request,
    tenantDaemon,
  }) => {
    const api = new ApiClient(request, tenantDaemon.adminUrl);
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
    tenantDaemon,
  }) => {
    const api = new ApiClient(request, tenantDaemon.adminUrl);
    const id = tenantId("dup-check");

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "First"));

    const resp = await request.post(`${tenantDaemon.adminUrl}/v1/tenants`, {
      data: createBody(id, "Second"),
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(409);

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });
});
