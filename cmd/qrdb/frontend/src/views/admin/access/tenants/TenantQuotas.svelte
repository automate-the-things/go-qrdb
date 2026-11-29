<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantQuotas: a tenant's resource limits, grouped as storage, access and
  data. 0 means the system default.
-->
<script lang="ts">
  import type { Client, TenantInfo, TenantQuotas } from "@qrdb/sdk";
  import { Button, Field, TextInput } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";

  let {
    client,
    tenant,
    onsaved,
  }: { client: Client; tenant: TenantInfo; onsaved: (t: TenantInfo) => void } = $props();

  type QuotaKey = Extract<keyof TenantQuotas, string>;
  interface QuotaField {
    readonly key: QuotaKey;
    readonly label: string;
    readonly testid: string;
    readonly hint?: string;
  }

  const groups: readonly { title: string; fields: readonly QuotaField[] }[] = [
    {
      title: "Storage",
      fields: [
        { key: "maxDatabases", label: "Databases", testid: "quota-max-databases" },
        { key: "maxRaftGroups", label: "Raft groups", testid: "quota-max-raft-groups" },
        { key: "maxReplicasPerGroup", label: "Replicas per group", testid: "quota-max-replicas-per-group" },
        { key: "maxTotalReplicas", label: "Replicas in total", testid: "quota-max-total-replicas" },
        { key: "maxStorageBytes", label: "Storage (bytes)", testid: "quota-max-storage-bytes" },
        { key: "maxDatabaseSizeBytes", label: "Database size (bytes)", testid: "quota-max-database-size-bytes" },
        { key: "maxDedicatedWalGroups", label: "Dedicated WAL groups", testid: "quota-max-dedicated-wal-groups" },
        {
          key: "systemBarrierQuota",
          label: "System barrier (bytes)",
          testid: "quota-system-barrier-quota",
          hint: "Bytes the tenant may keep under the shared system barrier. 0 turns it off, -1 is no limit.",
        },
      ],
    },
    {
      title: "Access",
      fields: [
        { key: "maxUsers", label: "Users", testid: "quota-max-users" },
        { key: "maxRoles", label: "Roles", testid: "quota-max-roles" },
        { key: "maxCertificates", label: "Certificates", testid: "quota-max-certificates" },
      ],
    },
    {
      title: "Data",
      fields: [
        { key: "maxCollections", label: "Collections", testid: "quota-max-collections" },
        { key: "maxKeys", label: "Keys", testid: "quota-max-keys" },
        { key: "maxBackups", label: "Backups", testid: "quota-max-backups" },
        { key: "maxVectorDims", label: "Vector dimensions", testid: "quota-max-vector-dims" },
        { key: "maxTsMetrics", label: "Time series metrics", testid: "quota-max-ts-metrics" },
      ],
    },
  ];

  const allKeys: QuotaKey[] = groups.flatMap((g) => g.fields.map((f) => f.key));

  let values: Record<string, string> = $state(fromQuotas((() => tenant.quotas)()));
  let errors: Record<string, string> = $state({});
  let saving = $state(false);

  function fromQuotas(q: TenantQuotas | undefined): Record<string, string> {
    const out: Record<string, string> = {};
    for (const k of allKeys) out[k] = String(q?.[k] ?? 0);
    return out;
  }

  async function save(e: SubmitEvent): Promise<void> {
    e.preventDefault();
    const next: Record<string, string> = {};
    const quotas: Record<string, number> = {};
    for (const k of allKeys) {
      const n = Number(values[k]);
      const min = k === "systemBarrierQuota" ? -1 : 0;
      if (!Number.isInteger(n) || n < min) next[k] = min < 0 ? "Enter a whole number, -1 or more." : "Enter a whole number, 0 or more.";
      quotas[k] = n;
    }
    errors = next;
    if (Object.keys(next).length > 0) return;
    saving = true;
    try {
      const resp = await client.tenants.updateQuotas({ tenantId: tenant.id, quotas: quotas as unknown as TenantQuotas });
      values = fromQuotas(resp.tenant.quotas);
      showToast("success", `Quotas saved for tenant ${tenant.id}.`);
      onsaved(resp.tenant);
    } catch (err: unknown) {
      showToast("error", errorText(err, "The quotas were not saved. Check the connection and try again."));
    } finally {
      saving = false;
    }
  }
</script>

<form novalidate class="flex flex-col gap-4" onsubmit={(e) => void save(e)} data-testid="tenant-quotas">
  {#each groups as group (group.title)}
    <Panel title={group.title} description="0 means the system default.">
      <div class="grid grid-cols-1 gap-3 md:grid-cols-2">
        {#each group.fields as f (f.key)}
          <Field label={f.label} hint={f.hint ?? ""} error={errors[f.key] ?? ""}>
            {#snippet control(a)}
              <TextInput {...a} type="number" bind:value={() => values[f.key] ?? "", (v: string) => (values[f.key] = v)} data-testid={f.testid} />
            {/snippet}
          </Field>
        {/each}
      </div>
    </Panel>
  {/each}
  <div class="flex justify-end">
    <Button variant="primary" type="submit" busy={saving} data-testid="save-quotas-btn">Save quotas</Button>
  </div>
</form>
