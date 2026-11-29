<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Enable encryption on a committed "none" system barrier: an online
  in-process migration re-encrypts all at-rest data under a new keyed
  strategy (docs/seal/enabling-encryption.md). The request omits tenant_id:
  this page drives the system barrier. A system migration comes back sealed
  under the new strategy, so the sealed status is the completion signal.
-->
<script lang="ts">
  import type { Client, EnableEncryptionRequest } from "@qrdb/sdk";
  import { onDestroy } from "svelte";
  import { Lock } from "@lucide/svelte";
  import { Button, Field, Select, Skeleton, TextInput } from "../../../components/ui/index.ts";
  import { sealStore, updateSealStatus } from "$stores/seal.svelte.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import KeysNotice from "./KeysNotice.svelte";

  let {
    client,
    inProgress = $bindable(false),
    success = $bindable(false),
  }: {
    client: Client;
    inProgress?: boolean;
    success?: boolean;
  } = $props();

  const strategies = [
    { value: "passphrase", label: "Passphrase" },
    { value: "shamir", label: "Shamir Secret Sharing" },
  ];
  const mechanisms = [
    { value: "swap", label: "Swap (default)" },
    { value: "in-place", label: "In-place" },
  ];
  const availabilities = [
    { value: "quiesced", label: "Quiesced (default)" },
    { value: "online", label: "Online" },
  ];

  let strategy = $state("passphrase");
  let passphrase = $state("");
  let threshold = $state("3");
  let total = $state("5");
  let mechanism = $state("swap");
  let availability = $state("quiesced");
  let busy = $state(false);
  let sealedAfter = $state(false);
  let enabledStrategy = $state("");
  let timer: ReturnType<typeof setInterval> | null = null;

  function stopPolling(): void {
    if (timer !== null) {
      clearInterval(timer);
      timer = null;
    }
  }

  function startPolling(): void {
    stopPolling();
    timer = setInterval(() => {
      void (async () => {
        try {
          const status = await client.seal.status();
          updateSealStatus(status);
          const keyed = status.strategy !== "none" && status.strategy !== "";
          if (keyed || status.sealed) {
            stopPolling();
            inProgress = false;
            success = true;
            sealedAfter = status.sealed;
            enabledStrategy = keyed ? status.strategy : strategy;
            showToast("success", "Encryption enabled");
          }
        } catch {
          // A transient failure while the data plane recycles: keep polling.
        }
      })();
    }, 1500);
  }

  onDestroy(stopPolling);

  async function enable(): Promise<void> {
    if (strategy === "passphrase" && passphrase.trim() === "") {
      showToast("warning", "Enter a passphrase to enable encryption with.");
      return;
    }
    busy = true;
    try {
      // Optional fields are omitted, not undefined (exactOptionalPropertyTypes).
      const req: EnableEncryptionRequest = {
        strategy: strategy as EnableEncryptionRequest["strategy"],
        mechanism: mechanism as NonNullable<EnableEncryptionRequest["mechanism"]>,
        availability: availability as NonNullable<EnableEncryptionRequest["availability"]>,
        ...(passphrase.trim() === "" ? {} : { passphrase }),
        ...(strategy === "shamir" ? { shamirThreshold: Number(threshold), shamirTotal: Number(total) } : {}),
      };
      const resp = await client.seal.enableEncryption(req);
      if (resp.status === "migration_started") {
        inProgress = true;
        showToast("info", "Encryption migration started");
        startPolling();
      } else {
        showToast("info", resp.status);
      }
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "Encryption could not be enabled");
    } finally {
      busy = false;
    }
  }
</script>

<div class="flex flex-col gap-4" data-testid="enable-encryption-wizard">
  {#if success}
    <KeysNotice tone="ok" data-testid="enable-encryption-success">
      Encryption enabled. This barrier now uses the <strong class="font-semibold">{enabledStrategy}</strong> strategy.
    </KeysNotice>
    {#if sealedAfter}
      <KeysNotice tone="warn" data-testid="enable-encryption-unseal-guidance">
        The barrier is now <strong class="font-semibold">sealed</strong>. Unseal it with the new
        {sealStore.strategy === "shamir" ? "Shamir share quorum" : "passphrase"} to resume serving data.
      </KeysNotice>
    {/if}
  {:else if inProgress}
    <KeysNotice tone="info" data-testid="enable-encryption-progress">
      <Skeleton lines={1} label="Migration in progress" />
      Migration in progress: re-encrypting at-rest data. This panel updates when the migration completes.
    </KeysNotice>
  {:else}
    <KeysNotice tone="info">
      Enable encryption with an online migration. All stored data is re-encrypted under a new keyed
      strategy; the data plane pauses briefly while the migration runs.
    </KeysNotice>
    <form
      class="flex max-w-xl flex-col gap-3"
      onsubmit={(e) => {
        e.preventDefault();
        void enable();
      }}
    >
      <Field label="Target strategy">
        {#snippet control(c)}
          <Select {...c} options={strategies} bind:value={strategy} data-testid="enable-encryption-strategy" />
        {/snippet}
      </Field>

      {#if strategy === "passphrase"}
        <Field label="Passphrase">
          {#snippet control(c)}
            <TextInput {...c} type="password" autocomplete="new-password" placeholder="Unseal passphrase" bind:value={passphrase} data-testid="enable-encryption-passphrase" />
          {/snippet}
        </Field>
      {:else}
        <div class="grid grid-cols-2 gap-3">
          <Field label="Threshold (M)">
            {#snippet control(c)}
              <TextInput {...c} type="number" min="1" max={total} bind:value={threshold} data-testid="enable-encryption-threshold" />
            {/snippet}
          </Field>
          <Field label="Total shares (N)">
            {#snippet control(c)}
              <TextInput {...c} type="number" min={threshold} max="10" bind:value={total} data-testid="enable-encryption-total" />
            {/snippet}
          </Field>
        </div>
        <Field label="Passphrase (optional)" hint="Used to derive the master key.">
          {#snippet control(c)}
            <TextInput {...c} type="password" autocomplete="new-password" bind:value={passphrase} data-testid="enable-encryption-shamir-passphrase" />
          {/snippet}
        </Field>
      {/if}

      <div class="grid grid-cols-2 gap-3">
        <Field label="Mechanism">
          {#snippet control(c)}
            <Select {...c} options={mechanisms} bind:value={mechanism} data-testid="enable-encryption-mechanism" />
          {/snippet}
        </Field>
        <Field label="Availability">
          {#snippet control(c)}
            <Select {...c} options={availabilities} bind:value={availability} data-testid="enable-encryption-availability" />
          {/snippet}
        </Field>
      </div>

      <div class="flex flex-wrap gap-2">
        <Button type="submit" variant="primary" size="sm" icon={Lock} {busy} disabled={busy} data-testid="enable-encryption-submit">
          Enable encryption
        </Button>
      </div>
    </form>
  {/if}
</div>
