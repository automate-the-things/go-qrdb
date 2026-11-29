<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantBarrierInit: initialize a tenant's own encryption barrier. The tenant
  admin chooses the strategy: none, passphrase or Shamir M-of-N. A Shamir
  barrier seals each share to an enrolled holder, who claims it from the CLI
  or the desktop app; no share is ever shown here.
-->
<script lang="ts">
  import type { Client, OfficerStatus, SealMode, TenantBarrierInitRequest, TenantBarrierInitResponse } from "@qrdb/sdk";
  import { Button, Field, Table, TextInput, type Column } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";

  let { client, tenantId, onchanged }: { client: Client; tenantId: string; onchanged: () => void } = $props();

  const strategies: readonly { id: SealMode; label: string; description: string }[] = [
    { id: "none", label: "None", description: "No tenant barrier. The tenant's data relies on the system barrier only." },
    { id: "passphrase", label: "Passphrase", description: "The barrier key comes from a passphrase, asked for at unseal." },
    { id: "shamir", label: "Shamir (M-of-N)", description: "The barrier key is split into N shares; any M of them unseal it." },
  ];

  let strategy = $state<SealMode>("passphrase");
  let passphrase = $state("");
  let confirm = $state("");
  let threshold = $state("3");
  let shares = $state("5");
  let busy = $state(false);
  let result = $state<TenantBarrierInitResponse | null>(null);
  let holders = $state<OfficerStatus[]>([]);
  let holdersLoading = $state(false);

  const holderColumns: readonly Column<OfficerStatus>[] = [
    { id: "username", label: "Holder", mono: true },
    { id: "shareIndex", label: "Share" },
    { id: "claim", label: "Claim" },
  ];

  const m = $derived(Number(threshold));
  const n = $derived(Number(shares));
  const passphraseError = $derived(passphrase !== "" && passphrase.length < 8 ? "Use at least 8 characters." : "");
  const confirmError = $derived(confirm !== "" && confirm !== passphrase ? "The passphrases do not match." : "");
  const sharesError = $derived(
    Number.isInteger(m) && Number.isInteger(n) && m > 0 && n > 0 && m <= n ? "" : "M must be 1 or more and no more than N.",
  );
  const valid = $derived(
    strategy === "none" ||
      (strategy === "passphrase" ? passphrase.length >= 8 && passphrase === confirm : sharesError === ""),
  );
  const chosen = $derived(strategies.find((s) => s.id === strategy));

  async function loadHolders(): Promise<void> {
    holdersLoading = true;
    try {
      holders = await client.officers.listTenantOfficers(tenantId);
    } catch {
      // The claim status is informational; the init itself succeeded.
    } finally {
      holdersLoading = false;
    }
  }

  async function submit(e: SubmitEvent): Promise<void> {
    e.preventDefault();
    if (!valid) return;
    busy = true;
    try {
      const req: TenantBarrierInitRequest = {
        tenantId,
        strategy,
        threshold: strategy === "shamir" ? m : 0,
        shares: strategy === "shamir" ? n : 0,
        ...(strategy === "passphrase" ? { passphrase } : {}),
      };
      const resp = await client.tenants.barrierInit(req);
      passphrase = "";
      confirm = "";
      if (strategy === "shamir") {
        result = resp;
        showToast("success", `Shamir barrier initialized for tenant "${tenantId}".`);
        await loadHolders();
      } else {
        showToast("success", `Barrier initialized for tenant "${tenantId}".`);
      }
      onchanged();
    } catch (err: unknown) {
      showToast("error", errorText(err, "The barrier was not initialized. Check the volume pool and try again."));
    } finally {
      busy = false;
    }
  }
</script>

{#if result !== null}
  <Panel
    title="Shamir barrier initialized"
    description="Each holder claims its sealed share with its own certificate, from the qrdb CLI or the desktop app. No share is shown here."
    data-testid="tenant-shamir-result"
  >
    {#snippet actions()}
      <Button size="sm" variant="ghost" busy={holdersLoading} onclick={() => void loadHolders()}>Refresh</Button>
    {/snippet}
    <div class="flex flex-col gap-3">
      <p class="text-sm text-bone">
        A {result.threshold ?? 0}-of-{result.shareCount ?? result.totalShares ?? 0} scheme. Holders claim with
        <span class="font-mono">qrdb tenant barrier-officer claim --tenant-id {tenantId}</span>.
      </p>
      <Table
        columns={holderColumns}
        rows={holders}
        rowkey={(h) => h.username}
        caption="Holder claim status"
        data-testid="tenant-officer-claim-status-table"
      >
        {#snippet cell(h, col)}
          {#if col.id === "username"}
            {h.username}
          {:else if col.id === "shareIndex"}
            #{h.shareIndex}
          {:else}
            {h.claimedAt ? "Claimed" : "Pending"}
          {/if}
        {/snippet}
        {#snippet empty()}No holders registered yet, or the claim status is unavailable.{/snippet}
      </Table>
      <div class="flex justify-end">
        <Button variant="primary" onclick={() => (result = null)} data-testid="tenant-shamir-done-btn">Done</Button>
      </div>
    </div>
  </Panel>
{:else}
  <Panel
    title="Initialize the barrier"
    description="A cryptographic barrier needs a storage volume pool on the daemon."
    data-testid="tenant-barrier-init"
  >
    <form novalidate class="flex flex-col gap-4" onsubmit={(e) => void submit(e)}>
      <div class="flex flex-col gap-1">
        <span class="text-sm font-medium text-bone" id="barrier-strategy-label">Strategy</span>
        <div class="flex flex-wrap gap-2" role="group" aria-labelledby="barrier-strategy-label">
          {#each strategies as s (s.id)}
            <Button
              size="sm"
              variant={strategy === s.id ? "primary" : "secondary"}
              aria-pressed={strategy === s.id}
              onclick={() => (strategy = s.id)}
              data-testid="barrier-strategy-{s.id}"
            >
              {s.label}
            </Button>
          {/each}
        </div>
        <p class="text-xs text-lichen">{chosen?.description}</p>
      </div>

      {#if strategy === "passphrase"}
        <Field id="barrier-passphrase" label="Passphrase" hint="At least 8 characters." error={passphraseError}>
          {#snippet control(a)}<TextInput {...a} type="password" autocomplete="new-password" bind:value={passphrase} />{/snippet}
        </Field>
        <Field id="barrier-passphrase-confirm" label="Confirm the passphrase" error={confirmError}>
          {#snippet control(a)}<TextInput {...a} type="password" autocomplete="new-password" bind:value={confirm} />{/snippet}
        </Field>
      {:else if strategy === "shamir"}
        <p class="text-sm text-lichen">
          Register the holders first. Each claims its own share; none is returned here.
        </p>
        <div class="grid grid-cols-2 gap-3">
          <Field id="barrier-threshold" label="Shares required (M)" error={sharesError}>
            {#snippet control(a)}<TextInput {...a} type="number" min="1" max="10" bind:value={threshold} />{/snippet}
          </Field>
          <Field id="barrier-shares" label="Total shares (N)">
            {#snippet control(a)}<TextInput {...a} type="number" min="1" max="10" bind:value={shares} />{/snippet}
          </Field>
        </div>
      {/if}

      <div class="flex justify-end">
        <Button variant="primary" type="submit" busy={busy} disabled={!valid} data-testid="tenant-barrier-init-submit">
          Initialize barrier
        </Button>
      </div>
    </form>
  </Panel>
{/if}
