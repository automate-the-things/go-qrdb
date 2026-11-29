<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantEntitlements: the storage features and isolation modes a tenant may
  choose for itself.
-->
<script lang="ts">
  import type { Client, TenantEntitlements, TenantInfo, TenantIsolationType } from "@qrdb/sdk";
  import { Button, Field, TextInput, Toggle } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";

  let {
    client,
    tenant,
    onsaved,
  }: { client: Client; tenant: TenantInfo; onsaved: (t: TenantInfo) => void } = $props();

  const modes: readonly TenantIsolationType[] = ["prefix", "barrier", "volume", "raft"];

  // The sheet re-mounts this section per tenant, so the initial value is the one to edit.
  const e0: TenantEntitlements | undefined = (() => tenant.entitlements)();
  let allowDedicatedRaft = $state(e0?.allowDedicatedRaft ?? false);
  let allowVolumeStorage = $state(e0?.allowVolumeStorage ?? false);
  let allowSystemManagedBarrier = $state(e0?.allowSystemManagedBarrier ?? false);
  let allowDedicatedWal = $state(e0?.allowDedicatedWal ?? false);
  let allowedModes: TenantIsolationType[] = $state([...((e0?.allowedIsolationModes ?? []) as TenantIsolationType[])]);
  let barrierModes = $state((e0?.allowedBarrierModes ?? []).join(", "));
  let saving = $state(false);

  function setMode(mode: TenantIsolationType, on: boolean): void {
    allowedModes = on ? [...allowedModes.filter((m) => m !== mode), mode] : allowedModes.filter((m) => m !== mode);
  }

  async function save(): Promise<void> {
    saving = true;
    try {
      const resp = await client.tenants.updateEntitlements({
        tenantId: tenant.id,
        entitlements: {
          allowedIsolationModes: [...allowedModes],
          allowDedicatedRaft,
          allowVolumeStorage,
          allowSystemManagedBarrier,
          allowDedicatedWal,
          allowedBarrierModes: barrierModes
            .split(",")
            .map((s) => s.trim())
            .filter((s) => s.length > 0),
        },
      });
      showToast("success", `Entitlements saved for tenant ${tenant.id}.`);
      onsaved(resp.tenant);
    } catch (err: unknown) {
      showToast("error", errorText(err, "The entitlements were not saved. Check the connection and try again."));
    } finally {
      saving = false;
    }
  }
</script>

<Panel title="Entitlements" description="What the tenant may choose for itself." data-testid="tenant-entitlements">
  <div class="flex flex-col gap-4">
    <div class="flex flex-col gap-2">
      <Toggle bind:checked={allowDedicatedRaft} label="Dedicated Raft groups" data-testid="entitlement-allow-dedicated-raft" />
      <Toggle bind:checked={allowVolumeStorage} label="Volume storage" data-testid="entitlement-allow-volume-storage" />
      <Toggle
        bind:checked={allowSystemManagedBarrier}
        label="System-managed barrier"
        data-testid="entitlement-allow-system-managed-barrier"
      />
      <Toggle bind:checked={allowDedicatedWal} label="Dedicated WAL" data-testid="entitlement-allow-dedicated-wal" />
    </div>
    <div>
      <h3 class="mb-2 text-sm font-medium text-bone">Allowed isolation modes</h3>
      <div class="flex flex-wrap gap-4">
        {#each modes as mode (mode)}
          <Toggle
            checked={allowedModes.includes(mode)}
            label={mode}
            data-testid="allowed-mode-{mode}"
            onchange={(on) => setMode(mode, on)}
          />
        {/each}
      </div>
    </div>
    <Field label="Allowed barrier modes" hint="Comma-separated, such as none, passphrase, shamir. Empty means the defaults.">
      {#snippet control(a)}
        <TextInput {...a} mono bind:value={barrierModes} data-testid="entitlement-allowed-barrier-modes" />
      {/snippet}
    </Field>
    <div class="flex justify-end">
      <Button variant="primary" busy={saving} onclick={() => void save()} data-testid="save-entitlements-btn">
        Save entitlements
      </Button>
    </div>
  </div>
</Panel>
