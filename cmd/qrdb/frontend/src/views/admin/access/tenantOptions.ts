// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/**
 * The tenant choices the Access pages offer in a Select. A server that
 * cannot list tenants (no permission, or no multitenancy) yields none.
 */
import type { Client } from "@qrdb/sdk";
import type { Option } from "../../../components/ui";

/** Every tenant the server lists, labelled by name. */
export async function tenantOptions(client: Client): Promise<Option[]> {
  try {
    const resp = await client.tenants.list();
    return (resp.tenants ?? []).map((t) => ({ value: t.id, label: t.name || t.id }));
  } catch {
    return [];
  }
}

/** The options with "All tenants" (value "") first, for a list filter. */
export async function tenantFilterOptions(client: Client): Promise<Option[]> {
  return [{ value: "", label: "All tenants" }, ...(await tenantOptions(client))];
}

/** Ensures the options hold the given tenant, so a Select can show it. */
export function withTenant(options: Option[], tenantId: string): Option[] {
  if (tenantId === "" || options.some((o) => o.value === tenantId)) return options;
  return [{ value: tenantId, label: tenantId }, ...options];
}
