// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * User CRUD real-backend spec.
 *
 * Validates POST /users, GET /users/list, GET /users/{id},
 * PUT /users/{id}, and DELETE /users/{id} against the live daemon.
 *
 * Wire contract (pkg/api/rest/handlers_users.go): uint64 Snowflake IDs
 * are encoded as JSON strings (proto3 convention) to avoid Number
 * precision loss; entity keys are snake_case (tenant_id, role_ids,
 * created_at, updated_at); list responses carry users/total/has_more;
 * query parameters are camelCase (tenantID, page, pageSize). A user is
 * created with an email, its login key: a create without one is refused
 * (400) unless it declares without_email_login_key.
 *
 * The daemon fixture runs with auth-enabled=false, so calls are
 * unauthenticated and the caller is the system tenant. A caller may create
 * users only in its own tenant ("caller in tenant system is not permitted
 * to create user in tenant default", pkg/tenant/errors.go), so the users
 * here live in tenant system.
 */

import { test, expect } from "./fixtures/daemon.ts";

interface UserResponse {
  // uint64 Snowflake IDs exceed Number.MAX_SAFE_INTEGER and arrive as
  // JSON strings.
  id: string;
  username: string;
  tenant_id: string;
  role_ids: string[];
  lifecycle: string;
  system: boolean;
  created_at: string;
  updated_at: string;
}

interface ListUsersResponse {
  users: UserResponse[];
  total: number;
  has_more: boolean;
}

function username(label: string): string {
  return `e2e-user-${label}-${Date.now()}`;
}

test.describe("User CRUD (real backend)", () => {
  test("POST /users creates user, appears in list", async ({
    request,
    daemon,
  }) => {
    const uname = username("create");

    const resp = await request.post(`${daemon.adminUrl}/users`, {
      data: { username: uname, email: `${uname}@example.com`, tenant_id: "system", role_ids: [] },
      headers: { "Content-Type": "application/json" },
    });

    expect(resp.status(), await resp.text()).toBe(201);
    const user = await resp.json() as UserResponse;
    expect(user.username).toBe(uname);
    expect(typeof user.id).toBe("string");
    expect(user.tenant_id).toBe("system");

    // Verify in list (tenant-scoped query).
    const listResp = await request.get(
      `${daemon.adminUrl}/users/list?tenantID=system`,
    );
    expect(listResp.ok()).toBe(true);
    const list = await listResp.json() as ListUsersResponse;
    expect(list.users.some((u) => u.id === user.id)).toBe(true);
    expect(typeof list.has_more).toBe("boolean");

    // Cleanup
    await request.delete(`${daemon.adminUrl}/users/${user.id}`);
  });

  test("GET /users/{id} returns created user", async ({ request, daemon }) => {
    const uname = username("get");

    const createResp = await request.post(`${daemon.adminUrl}/users`, {
      data: { username: uname, email: `${uname}@example.com`, tenant_id: "system", role_ids: [] },
      headers: { "Content-Type": "application/json" },
    });

    // The setup create must succeed: a 501 or any other refusal fails the
    // case instead of passing it unexercised.
    expect(createResp.status(), await createResp.text()).toBe(201);
    const user = await createResp.json() as UserResponse;

    const getResp = await request.get(`${daemon.adminUrl}/users/${user.id}`);
    expect(getResp.ok()).toBe(true);
    const fetched = await getResp.json() as UserResponse;
    expect(fetched.id).toBe(user.id);
    expect(fetched.username).toBe(uname);

    // Cleanup
    await request.delete(`${daemon.adminUrl}/users/${user.id}`);
  });

  test("DELETE /users/{id} removes user", async ({ request, daemon }) => {
    const uname = username("delete");

    const createResp = await request.post(`${daemon.adminUrl}/users`, {
      data: { username: uname, email: `${uname}@example.com`, tenant_id: "system", role_ids: [] },
      headers: { "Content-Type": "application/json" },
    });

    // The setup create must succeed: a 501 or any other refusal fails the
    // case instead of passing it unexercised.
    expect(createResp.status(), await createResp.text()).toBe(201);
    const user = await createResp.json() as UserResponse;

    const deleteResp = await request.delete(
      `${daemon.adminUrl}/users/${user.id}`,
    );
    expect(deleteResp.status()).toBe(204);

    const getResp = await request.get(`${daemon.adminUrl}/users/${user.id}`);
    expect(getResp.status()).toBe(404);
  });

  test("PUT /users/{id} updates username", async ({ request, daemon }) => {
    const uname = username("update");
    const newName = username("updated");

    const createResp = await request.post(`${daemon.adminUrl}/users`, {
      data: { username: uname, email: `${uname}@example.com`, tenant_id: "system", role_ids: [] },
      headers: { "Content-Type": "application/json" },
    });

    // The setup create must succeed: a 501 or any other refusal fails the
    // case instead of passing it unexercised.
    expect(createResp.status(), await createResp.text()).toBe(201);
    const user = await createResp.json() as UserResponse;

    const updateResp = await request.put(`${daemon.adminUrl}/users/${user.id}`, {
      data: { username: newName, role_ids: [] },
      headers: { "Content-Type": "application/json" },
    });

    expect(updateResp.ok()).toBe(true);
    const updated = await updateResp.json() as UserResponse;
    expect(updated.username).toBe(newName);

    // Cleanup
    await request.delete(`${daemon.adminUrl}/users/${user.id}`);
  });
});
