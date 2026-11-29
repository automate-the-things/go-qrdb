<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantBarrier: a tenant's own encryption barrier. The status on top; under
  it one action at a time: initialize, unseal or enable encryption.
-->
<script lang="ts">
  import type { Client, TenantBarrierStatusResponse } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { RefreshCw } from "@lucide/svelte";
  import { Button, SegmentedControl, StatusDot, type Option } from "../../../../components/ui";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";
  import TenantBarrierInit from "./TenantBarrierInit.svelte";
  import TenantBarrierUnseal from "./TenantBarrierUnseal.svelte";
  import TenantEnableEncryption from "./TenantEnableEncryption.svelte";

  let { client, tenantId }: { client: Client; tenantId: string } = $props();

  const actionOptions: readonly Option[] = [
    { value: "init", label: "Initialize" },
    { value: "unseal", label: "Unseal" },
    { value: "enable", label: "Enable encryption" },
  ];

  let status = $state<TenantBarrierStatusResponse | null>(null);
  let loading = $state(true);
  let statusError = $state("");
  let action = $state("init");
  let chose = false;

  const summary = $derived.by(() => {
    if (status === null) return "";
    if (!status.initialized) return "Not initialized";
    const strategy = status.strategy === "shamir" ? `Shamir ${status.shamirThreshold ?? 0} of ${status.shamirTotal ?? 0}` : status.strategy;
    return `${strategy || "none"}, ${status.sealed ? "sealed" : "unsealed"}`;
  });

  async function load(): Promise<void> {
    loading = true;
    try {
      status = await client.tenants.barrierStatus(tenantId);
      statusError = "";
      if (!chose) {
        action = !status.initialized ? "init" : status.sealed ? "unseal" : status.strategy === "none" ? "enable" : "init";
        // Pick the default once: a re-read after an action keeps that
        // action's result on screen.
        chose = true;
      }
    } catch (err: unknown) {
      const text = errorText(err, "The barrier status did not load. Check the connection and refresh.");
      if (/not initialized/i.test(text)) {
        // A tenant whose barrier was never initialized has no status to read:
        // the server answers ErrTenantNotInitialized. Show it as such.
        status = { tenantId, sealed: true, initialized: false, strategy: "", hardwareBacked: false } as TenantBarrierStatusResponse;
        statusError = "";
        if (!chose) {
          action = "init";
          chose = true;
        }
        return;
      }
      statusError = text;
    } finally {
      loading = false;
    }
  }

  onMount(() => void load());
</script>

<div class="flex flex-col gap-4" data-testid="tenant-barrier">
  <Panel title="Barrier status">
    {#snippet actions()}
      <Button size="sm" variant="ghost" icon={RefreshCw} busy={loading} onclick={() => void load()} aria-label="Refresh the barrier status">
        Refresh
      </Button>
    {/snippet}
    {#if statusError}
      <p class="text-sm text-wax" role="alert" data-testid="tenant-barrier-status-error">{statusError}</p>
    {:else if status !== null}
      <p class="text-sm text-bone" data-testid="tenant-barrier-status">
        <StatusDot tone={status.initialized && !status.sealed ? "ok" : "warn"} label={summary} />
      </p>
    {:else}
      <p class="text-sm text-lichen">Loading the barrier status.</p>
    {/if}
  </Panel>

  <SegmentedControl
    bind:value={action}
    options={actionOptions}
    label="Barrier action"
    onchange={() => (chose = true)}
    data-testid="tenant-barrier-action"
  />

  {#if action === "init"}
    <TenantBarrierInit {client} {tenantId} onchanged={() => void load()} />
  {:else if action === "unseal"}
    <TenantBarrierUnseal {client} {tenantId} {status} onchanged={() => void load()} />
  {:else}
    <TenantEnableEncryption {client} {tenantId} onchanged={() => void load()} />
  {/if}
</div>
