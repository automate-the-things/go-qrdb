<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantUnsealSheet: unseals a tenant's own barrier. A passphrase barrier is
  unsealed here; a Shamir barrier opens through a quorum of its holders, who
  submit from the CLI or the desktop app with their own keys, so this sheet
  takes no share.
-->
<script lang="ts">
  import type { Client, TenantBarrierStatusResponse } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { RefreshCw, Unlock } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, Field, Sheet, TextInput } from "../../../components/ui/index.ts";
  import { errorText } from "../tenantDefault.ts";

  let {
    client,
    tenantId,
    open,
    onclose,
    onchanged,
  }: {
    client: Client;
    tenantId: string;
    open: boolean;
    onclose: () => void;
    onchanged: () => void;
  } = $props();

  let status = $state<TenantBarrierStatusResponse | null>(null);
  let statusLoading = $state(false);
  let passphrase = $state("");
  let busy = $state(false);

  // Every opening (or a switch to another tenant) re-reads the barrier status.
  $effect(() => {
    const id = tenantId;
    if (open && id !== "") {
      untrack(() => {
        status = null;
        passphrase = "";
        void fetchStatus(id);
      });
    }
  });

  /** Fetches the barrier status of the tenant being unsealed. */
  async function fetchStatus(id: string): Promise<void> {
    statusLoading = true;
    try {
      const s = await client.tenants.barrierStatus(id);
      if (id === tenantId) status = s;
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to fetch tenant barrier status"));
    } finally {
      statusLoading = false;
    }
  }

  /** Unseals a passphrase-held tenant barrier. */
  async function submit(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (busy) return;
    const id = tenantId;
    const key = passphrase;
    if (key === "") {
      showToast("warning", "The passphrase is required.");
      return;
    }
    busy = true;
    try {
      await client.tenants.barrierUnseal({ tenantId: id, key });
      passphrase = "";
      showToast("success", `Tenant "${id}" barrier unsealed.`);
      onclose();
      onchanged();
    } catch (err: unknown) {
      showToast("error", errorText(err, "Failed to unseal the tenant barrier"));
      await fetchStatus(id);
    } finally {
      busy = false;
    }
  }
</script>

<Sheet
  {open}
  title="Unseal Barrier — {tenantId}"
  description="Open this tenant's own encryption barrier so its data can be read."
  {onclose}
  data-testid="tenant-unseal-sheet"
>
  {#if statusLoading && status === null}
    <p class="text-sm text-lichen" role="status">Reading the barrier status…</p>
  {:else if status !== null && !status.sealed}
    <p class="text-sm text-bone" data-testid="tenant-unseal-unsealed">
      This tenant's barrier is unsealed.
    </p>
  {:else if status?.strategy === "shamir"}
    <!-- A Shamir barrier opens through a holder quorum; the holders' keys never enter this page. -->
    <div class="flex flex-col gap-3">
      <p class="text-sm text-bone" data-testid="tenant-unseal-quorum">
        This barrier is held by its share holders:
        {status.shamirThreshold ?? 0} of {status.shamirTotal ?? 0} must submit. Each holder submits from
        the qrdb CLI (<span class="font-mono">qrdb tenant barrier-quorum submit --op unseal</span>)
        or the desktop app.
      </p>
      <div>
        <Button
          size="sm"
          icon={RefreshCw}
          busy={statusLoading}
          onclick={() => void fetchStatus(tenantId)}>Check again</Button
        >
      </div>
    </div>
  {:else}
    <form
      id="tenant-unseal-form"
      novalidate
      class="flex flex-col gap-3"
      onsubmit={(e) => void submit(e)}
    >
      <Field id="tenant-unseal-passphrase" label="Unseal passphrase">
        {#snippet control(a)}
          <TextInput
            {...a}
            type="password"
            autocomplete="current-password"
            placeholder="Unseal passphrase"
            bind:value={passphrase}
            data-testid="tenant-unseal-passphrase"
          />
        {/snippet}
      </Field>
      <div>
        <Button
          variant="primary"
          type="submit"
          icon={Unlock}
          disabled={passphrase === ""}
          {busy}
          data-testid="tenant-unseal-submit">Unseal</Button
        >
      </div>
    </form>
  {/if}
</Sheet>
