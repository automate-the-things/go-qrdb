<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  PoliciesPage: the caller tenant's ABAC policies. Select one to open its
  sheet. Deep links: #/access/policies?sheet=policy-<policy name>, ?sheet=new.
  REST only: the desktop client has no ABAC binding, so the page says so.
-->
<script lang="ts">
  import type { AbacPolicy, Client } from "@qrdb/sdk";
  import { NotImplementedError } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Plus, ScrollText } from "@lucide/svelte";
  import { Button, EmptyState, StatusDot, Table, type Column } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { closeSheet, openSheet, routerStore } from "../../../../lib/router/router.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import PageHead from "../PageHead.svelte";
  import PolicySheet from "./PolicySheet.svelte";
  import { policyEnabled } from "./policyDocument.ts";

  let { client }: { client: Client } = $props();

  let policies: AbacPolicy[] = $state([]);
  let loading = $state(true);
  let unsupported = $state(false);

  const columns: readonly Column<AbacPolicy>[] = [
    { id: "name", label: "Name", value: (p) => p.metadata.name, sortable: true },
    { id: "tenant", label: "Tenant", value: (p) => p.metadata.tenant, sortable: true },
    { id: "rules", label: "Rules", value: (p) => p.spec.rules.length, numeric: true, sortable: true },
    { id: "priority", label: "Priority", value: (p) => p.metadata.priority ?? 0, numeric: true, sortable: true },
    { id: "enabled", label: "Status", value: (p) => (policyEnabled(p) ? "Enabled" : "Disabled"), sortable: true },
  ];

  const sheet = $derived(routerStore.sheet);
  // A record sheet carries the policy- prefix so a policy named "new" cannot
  // open the create sheet; any other value opens nothing.
  const POLICY_SHEET = "policy-";
  const sheetPolicyName = $derived(sheet.startsWith(POLICY_SHEET) ? sheet.slice(POLICY_SHEET.length) : null);

  async function load(): Promise<void> {
    loading = true;
    try {
      policies = await client.policies.list();
    } catch (err: unknown) {
      if (err instanceof NotImplementedError) {
        unsupported = true;
      } else {
        showToast("error", errorText(err, "The policies did not load. Check the connection and refresh."));
      }
    } finally {
      loading = false;
    }
  }

  onMount(() => void load());
</script>

<PageHead title="Policies" description="Attribute-based rules that allow or deny actions on resources.">
  {#snippet actions()}
    {#if !unsupported}
      <Button variant="primary" icon={Plus} onclick={() => openSheet("new")} data-testid="policies-create">Create policy</Button>
    {/if}
  {/snippet}
</PageHead>

{#if unsupported}
  <EmptyState
    icon={ScrollText}
    title="Policies run over the REST API only"
    description="Connect to a daemon over the web client, or use the qrdb CLI, to manage ABAC policies."
    data-testid="policies-unsupported"
  />
{:else if !loading && policies.length === 0}
  <EmptyState
    icon={ScrollText}
    title="No policies yet"
    description="Create a policy to allow or deny actions by user, role or attribute."
    actionLabel="Create policy"
    onaction={() => openSheet("new")}
    data-testid="policies-empty"
  />
{:else}
  <Table
    {columns}
    rows={policies}
    rowkey={(p) => p.metadata.name}
    caption="Policies"
    filterable
    pageSize={25}
    onrowclick={(p) => openSheet(`${POLICY_SHEET}${p.metadata.name}`)}
    data-testid="policies-table"
  >
    {#snippet cell(p, col)}
      {#if col.id === "tenant"}
        {p.metadata.tenant}
      {:else if col.id === "rules"}
        {p.spec.rules.length}
      {:else if col.id === "priority"}
        {p.metadata.priority ?? 0}
      {:else if col.id === "enabled"}
        <StatusDot tone={policyEnabled(p) ? "ok" : "neutral"} label={policyEnabled(p) ? "Enabled" : "Disabled"} />
      {:else}
        <span class="font-mono">{p.metadata.name}</span>
      {/if}
    {/snippet}
    {#snippet empty()}No policy matches. Clear the filter to see all policies.{/snippet}
  </Table>
{/if}

{#if (sheet === "new" || sheetPolicyName !== null) && !unsupported}
  {#key sheet}
    <PolicySheet {client} name={sheetPolicyName} onclose={closeSheet} onsaved={() => void load()} />
  {/key}
{/if}
