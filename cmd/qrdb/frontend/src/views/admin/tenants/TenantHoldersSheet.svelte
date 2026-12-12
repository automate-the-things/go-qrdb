<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantHoldersSheet: the share holders of a tenant's Shamir barrier, holder
  enrolment, and rekey and revocation rounds on it. A quorum of the current
  holders completes a round from the CLI or the desktop app; their keys never
  enter this page.
-->
<script lang="ts">
  import type {
    Client,
    OfficerRegisterRequest,
    OfficerRegisterResponse,
    OfficerStatus,
  } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { RefreshCw } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, Sheet, Table } from "../../../components/ui/index.ts";
  import type { Column } from "../../../components/ui/index.ts";
  import HolderRekeyPanel from "../../../components/HolderRekeyPanel.svelte";
  import HolderEnrolmentForms from "../../../components/wizard/HolderEnrolmentForms.svelte";
  import { errorText } from "../tenantDefault.ts";

  let {
    client,
    tenantId,
    open,
    onclose,
  }: { client: Client; tenantId: string; open: boolean; onclose: () => void } = $props();

  const columns: Column<OfficerStatus>[] = [
    { id: "username", label: "Holder", mono: true },
    { id: "role", label: "Role" },
    { id: "shareIndex", label: "Share #", numeric: true },
    {
      id: "claim",
      label: "Claim",
      value: (h) => (h.claimedAt ? "Claimed" : h.sharePending ? "Pending" : "Not claimed"),
    },
  ];

  let holders = $state<OfficerStatus[]>([]);
  let loading = $state(false);
  let showEnrol = $state(false);
  let enrolRegistered = $state(0);

  // Every opening (or a switch to another tenant) re-reads the holder list.
  $effect(() => {
    const id = tenantId;
    if (open && id !== "") {
      untrack(() => {
        holders = [];
        showEnrol = false;
        enrolRegistered = 0;
        void fetchHolders(id);
      });
    }
  });

  /** Lists the tenant barrier's share holders. */
  async function fetchHolders(id: string): Promise<void> {
    loading = true;
    try {
      const list = await client.officers.listTenantOfficers(id);
      if (id === tenantId) holders = list;
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to list the tenant's share holders"));
    } finally {
      loading = false;
    }
  }

  /** Registers one holder on the open tenant and reloads the holder list. */
  async function enrol(req: OfficerRegisterRequest): Promise<OfficerRegisterResponse> {
    const id = tenantId;
    const resp = await client.officers.registerTenantOfficer({ tenantId: id, ...req });
    void fetchHolders(id);
    return resp;
  }
</script>

<Sheet
  {open}
  title="Share Holders — {tenantId}"
  description="The holders of this tenant's Shamir barrier. Each holds one share of the unseal key and claims and submits from the qrdb CLI or the desktop app."
  {onclose}
  data-testid="tenant-holders-panel"
>
  <div class="flex flex-col gap-4">
    <div class="flex justify-end">
      <Button
        size="sm"
        variant="ghost"
        icon={RefreshCw}
        busy={loading}
        aria-label="Refresh share holders"
        onclick={() => void fetchHolders(tenantId)}>Refresh</Button
      >
    </div>

    {#if loading && holders.length === 0}
      <p class="text-sm text-lichen" role="status">Loading share holders…</p>
    {:else if holders.length === 0}
      <p class="rounded-lg border border-pewter p-4 text-center text-sm text-lichen">
        No share holders enrolled.
      </p>
    {:else}
      <Table
        caption="Share holders of tenant {tenantId}"
        {columns}
        rows={holders}
        rowkey={(h) => h.username}
        data-testid="tenant-holders-table"
      />
    {/if}

    <section
      aria-label="Enrol a holder"
      class="flex flex-col gap-4 border-t border-pewter pt-4"
      data-testid="tenant-holder-enrol"
    >
      <div>
        <Button
          size="sm"
          aria-expanded={showEnrol}
          onclick={() => {
            showEnrol = !showEnrol;
            enrolRegistered = 0;
          }}
          data-testid="tenant-holder-enrol-toggle"
          >{showEnrol ? "Cancel enrolment" : "Enrol holder"}</Button
        >
      </div>
      {#if showEnrol}
        <HolderEnrolmentForms {client} count={1} bind:registeredCount={enrolRegistered} {enrol} />
      {/if}
    </section>

    <div class="border-t border-pewter pt-4">
      <HolderRekeyPanel
        submitCommand="qrdb tenant barrier-quorum submit --op rekey"
        onStartRekey={(r) =>
          client.officers.startTenantRekey({
            tenantId,
            threshold: r.threshold,
            policy: r.policy,
          })}
        onRevoke={(r) =>
          client.officers.revokeTenantOfficer({
            tenantId,
            username: r.username,
            ...(r.threshold > 0 ? { threshold: r.threshold } : {}),
          })}
      />
    </div>
  </div>
</Sheet>
