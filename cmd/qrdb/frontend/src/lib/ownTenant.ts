// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import type { Client } from "@qrdb/sdk";

/** Whether a tenant page is proven to be the caller's own tenant. */
export type OwnTenantProof = { proven: true } | { proven: false; reason: string };

/**
 * Proves that tenantId is the caller's own tenant, from the server's own
 * answer. No shipped call returns the caller's tenant, so the proof is the
 * trust-anchor list: the server answers it only for the caller's own tenant
 * (tenant.Confine, no system-tenant lift). A success proves ownership; any
 * failure (cross-tenant refusal, missing permission, not configured,
 * network) is "not proven". An empty tenantId is never proven and makes no
 * call, because the server reads an empty tenant as the caller's own.
 */
export async function proveOwnTenant(client: Client, tenantId: string): Promise<OwnTenantProof> {
  if (tenantId.trim() === "") {
    return { proven: false, reason: "no tenant is named on this page" };
  }
  try {
    await client.tenants.listTrustAnchors(tenantId);
    return { proven: true };
  } catch (err: unknown) {
    const reason = err instanceof Error && err.message !== "" ? err.message : "the ownership check failed";
    return { proven: false, reason };
  }
}
