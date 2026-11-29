<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantHolders: the share holders of a tenant's Shamir barrier, holder
  enrolment, and rekey and revocation rounds. A quorum of the current holders
  completes a round from the CLI or the desktop app.
-->
<script lang="ts">
  import type { Client, OfficerRegisterRequest, OfficerRegisterResponse, OfficerStatus } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { RefreshCw } from "@lucide/svelte";
  import { Button, Table, type Column } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import HolderRekeyPanel from "../../../../components/HolderRekeyPanel.svelte";
  import HolderEnrolmentForms from "../../../../components/wizard/HolderEnrolmentForms.svelte";
  import Panel from "../Panel.svelte";

  let { client, tenantId }: { client: Client; tenantId: string } = $props();

  let holders = $state<OfficerStatus[]>([]);
  let loading = $state(true);
  let enrolling = $state(false);
  let registered = $state(0);

  const columns: readonly Column<OfficerStatus>[] = [
    { id: "username", label: "Holder", mono: true, sortable: true },
    { id: "role", label: "Role", sortable: true },
    { id: "shareIndex", label: "Share" },
    { id: "claim", label: "Claim" },
  ];

  async function load(): Promise<void> {
    loading = true;
    try {
      holders = await client.officers.listTenantOfficers(tenantId);
    } catch (err: unknown) {
      showToast("error", errorText(err, "The share holders did not load. Check the connection and refresh."));
    } finally {
      loading = false;
    }
  }

  async function enrol(req: OfficerRegisterRequest): Promise<OfficerRegisterResponse> {
    const resp = await client.officers.registerTenantOfficer({ tenantId, ...req });
    void load();
    return resp;
  }

  onMount(() => void load());
</script>

<div class="flex flex-col gap-4" data-testid="tenant-holders-panel">
  <Panel
    title="Share holders"
    description="Each holds one share of the barrier key and claims and submits from the qrdb CLI or the desktop app."
  >
    {#snippet actions()}
      <Button size="sm" variant="ghost" icon={RefreshCw} busy={loading} onclick={() => void load()} aria-label="Refresh share holders">
        Refresh
      </Button>
    {/snippet}
    <Table {columns} rows={holders} rowkey={(h) => h.username} caption="Share holders" data-testid="tenant-holders-table">
      {#snippet cell(h, col)}
        {#if col.id === "username"}
          {h.username}
        {:else if col.id === "role"}
          {h.role}
        {:else if col.id === "shareIndex"}
          {h.shareIndex}
        {:else}
          {h.claimedAt ? "Claimed" : h.sharePending ? "Pending" : "Not claimed"}
        {/if}
      {/snippet}
      {#snippet empty()}No share holders enrolled.{/snippet}
    </Table>
  </Panel>

  <Panel title="Enrol a holder" data-testid="tenant-holder-enrol">
    {#snippet actions()}
      <Button
        size="sm"
        onclick={() => {
          enrolling = !enrolling;
          registered = 0;
        }}
        data-testid="tenant-holder-enrol-toggle"
      >
        {enrolling ? "Cancel enrolment" : "Enrol holder"}
      </Button>
    {/snippet}
    {#if enrolling}
      <HolderEnrolmentForms {client} count={1} bind:registeredCount={registered} {enrol} />
    {:else}
      <p class="text-sm text-lichen">Register a holder's certificate before it can take a share.</p>
    {/if}
  </Panel>

  <HolderRekeyPanel
    submitCommand="qrdb tenant barrier-quorum submit --op rekey"
    onStartRekey={(r) => client.officers.startTenantRekey({ tenantId, threshold: r.threshold, policy: r.policy })}
    onRevoke={(r) =>
      client.officers.revokeTenantOfficer({
        tenantId,
        username: r.username,
        ...(r.threshold > 0 ? { threshold: r.threshold } : {}),
      })}
  />
</div>
