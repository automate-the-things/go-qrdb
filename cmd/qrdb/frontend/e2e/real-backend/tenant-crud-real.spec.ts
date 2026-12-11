// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * Tenant CRUD real-backend spec — regression coverage for bug #7.
 *
 * Validates that POST /v1/tenants, GET /v1/tenants/list,
 * GET /v1/tenants/{id}, PUT /v1/tenants/{id}, and
 * DELETE /v1/tenants/{id} all behave according to the server contract.
 */

import { mergeTests } from "@playwright/test";
import { test as daemonTest } from "./fixtures/daemon.ts";
import { test as sealedTest } from "./fixtures/sealed-daemon.ts";
import { tenantAdmin } from "./fixtures/officer-bootstrap.ts";
import { ApiClient } from "./fixtures/api.ts";
import type { TenantInfo, ListTenantsResponse } from "./fixtures/api.ts";

// Tenant onboarding is served only by a node with a barrier (see
// fixtures/sealed-daemon.ts initializedDaemon), so the CRUD cases run on an
// initialized node; the fail-closed cases run on the shared no-seal daemon.
const test = mergeTests(daemonTest, sealedTest);
const { expect } = test;

/** Returns a test-scoped unique tenant ID to avoid cross-test pollution. */
function tenantId(label: string): string {
  return `e2e-${label}-${Date.now()}`;
}

/** The create body main's onboarding accepts: an id and its first admin. */
function createBody(id: string, name: string, isolation_type: string): Record<string, unknown> {
  return { id, name, isolation_type, ...tenantAdmin(id) };
}

test.describe("Tenant CRUD (real backend)", () => {
  test("POST /v1/tenants creates a tenant with prefix isolation", async ({
    request,
    initializedDaemon,
  }) => {
    const api = new ApiClient(request, initializedDaemon.adminUrl);
    const id = tenantId("create-prefix");

    const tenant = await api.post<TenantInfo>("/v1/tenants", createBody(id, "Create Prefix Test", "prefix"));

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

  test("POST /v1/tenants with barrier isolation fails closed without seal", async ({
    request,
    daemon,
  }) => {
    // The shared real-backend daemon runs WITHOUT the seal subsystem.
    // Barrier isolation is strictly opt-in and fail-closed: a node with no
    // barrier registry builds no certificate provider and so no tenant
    // onboarding (pkg/server/lifecycle/lifecycle.go buildEnrollmentServices:
    // "A node without a certificate provider gets neither service"), and
    // POST /v1/tenants answers 501 "rest: service not implemented: tenant
    // onboarding" rather than provisioning an unencrypted "barrier" tenant.
    const id = tenantId("create-barrier");

    const resp = await request.post(`${daemon.adminUrl}/v1/tenants`, {
      data: createBody(id, "Create Barrier Test", "barrier"),
      headers: { "Content-Type": "application/json" },
    });
    const text = await resp.text();
    expect(resp.status(), text).toBe(501);
    expect(text).toContain("tenant onboarding");

    // The tenant must NOT have been created.
    const api = new ApiClient(request, daemon.adminUrl);
    const status = await api.getStatus(`/v1/tenants/${id}`);
    expect(status).toBe(404);
  });

  test("GET /v1/tenants/list includes newly created tenant", async ({
    request,
    initializedDaemon,
  }) => {
    const api = new ApiClient(request, initializedDaemon.adminUrl);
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
    initializedDaemon,
  }) => {
    const api = new ApiClient(request, initializedDaemon.adminUrl);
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

  test("PUT /v1/tenants/{id} isolation change to barrier fails closed (422) without seal", async ({
    request,
    daemon,
  }) => {
    // The no-seal daemon can onboard no tenant (see the POST case above), so
    // the tenant it holds is the system tenant. Barrier isolation requires
    // the seal subsystem: the change is refused with 422
    // (pkg/tenant/kv_service.go ErrBarrierIsolationUnavailable, "tenant:
    // barrier isolation requires the seal subsystem (disabled)").
    const api = new ApiClient(request, daemon.adminUrl);
    const before = await api.get<TenantInfo>("/v1/tenants/system");
    const resp = await request.put(`${daemon.adminUrl}/v1/tenants/system`, {
      data: { isolation_type: "barrier" },
      headers: { "Content-Type": "application/json" },
    });
    const text = await resp.text();
    expect(resp.status(), text).toBe(422);
    expect(text).toContain("requires the seal subsystem");

    // The tenant must be unchanged.
    const fetched = await api.get<TenantInfo>("/v1/tenants/system");
    expect(fetched.isolation_type).toBe(before.isolation_type);
    expect(fetched.isolation_type).not.toBe("barrier");
  });

  test("DELETE /v1/tenants/{id} removes the tenant", async ({
    request,
    initializedDaemon,
  }) => {
    const api = new ApiClient(request, initializedDaemon.adminUrl);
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
    initializedDaemon,
  }) => {
    const api = new ApiClient(request, initializedDaemon.adminUrl);
    const id = tenantId("dup-check");

    await api.post<TenantInfo>("/v1/tenants", createBody(id, "First", "prefix"));

    const resp = await request.post(`${initializedDaemon.adminUrl}/v1/tenants`, {
      data: createBody(id, "Second", "prefix"),
      headers: { "Content-Type": "application/json" },
    });
    expect(resp.status()).toBe(409);

    // Cleanup
    await api.delete(`/v1/tenants/${id}`);
  });
});
