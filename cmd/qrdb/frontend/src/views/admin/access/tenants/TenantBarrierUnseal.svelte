<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantBarrierUnseal: unseal a tenant's barrier. A passphrase barrier takes
  its passphrase here; a Shamir barrier opens through a quorum of its holders,
  who submit from the CLI or the desktop app, so their keys never enter this
  page.
-->
<script lang="ts">
  import type { Client, TenantBarrierStatusResponse } from "@qrdb/sdk";
  import { Button, Field, TextInput } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";

  let {
    client,
    tenantId,
    status,
    onchanged,
  }: {
    client: Client;
    tenantId: string;
    status: TenantBarrierStatusResponse | null;
    onchanged: () => void;
  } = $props();

  let passphrase = $state("");
  let busy = $state(false);

  async function submit(e: SubmitEvent): Promise<void> {
    e.preventDefault();
    if (passphrase === "") return;
    busy = true;
    try {
      await client.tenants.barrierUnseal({ tenantId, key: passphrase });
      passphrase = "";
      showToast("success", `Tenant "${tenantId}" barrier unsealed.`);
    } catch (err: unknown) {
      showToast("error", errorText(err, "The barrier was not unsealed. Check the passphrase and try again."));
    } finally {
      busy = false;
      onchanged();
    }
  }
</script>

<Panel title="Unseal the barrier" data-testid="tenant-barrier-unseal">
  {#if status !== null && status.initialized && !status.sealed}
    <p class="text-sm text-lichen" data-testid="tenant-unseal-open">This tenant's barrier is unsealed.</p>
  {:else if status?.strategy === "shamir"}
    <div class="flex flex-col gap-3">
      <p class="text-sm text-bone" data-testid="tenant-unseal-quorum">
        This barrier is held by its share holders: {status.shamirThreshold ?? 0} of {status.shamirTotal ?? 0} must
        submit. Each holder submits from the qrdb CLI
        (<span class="font-mono">qrdb tenant barrier-quorum submit --op unseal</span>) or the desktop app.
      </p>
      <div class="flex justify-end">
        <Button size="sm" onclick={onchanged}>Check again</Button>
      </div>
    </div>
  {:else}
    <form novalidate class="flex flex-col gap-4" onsubmit={(e) => void submit(e)}>
      <Field label="Passphrase">
        {#snippet control(a)}
          <TextInput {...a} type="password" autocomplete="current-password" bind:value={passphrase} data-testid="tenant-unseal-passphrase" />
        {/snippet}
      </Field>
      <div class="flex justify-end">
        <Button variant="primary" type="submit" busy={busy} disabled={passphrase === ""} data-testid="tenant-unseal-submit">
          Unseal
        </Button>
      </div>
    </form>
  {/if}
</Panel>
