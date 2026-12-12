<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantEnableEncryptionSheet: enables at-rest encryption for a tenant whose
  dedicated barrier was initialized with strategy "none". An in-process
  migration re-encrypts all of that tenant's data under a new keyed strategy.
  The request always carries tenant_id, so the server scopes the migration to
  the tenant's own barrier, never the shared system barrier. The migration is
  asynchronous: after "migration_started" the tenant barrier status is polled
  until its strategy is no longer "none". Re-encrypting cannot be undone, so
  it is confirmed first. See docs/seal/enabling-encryption.md.
-->
<script lang="ts">
  import type { Client, EnableEncryptionRequest } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { CheckCircle, Lock } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import {
    Button,
    ConfirmDialog,
    Field,
    Select,
    Sheet,
    TextInput,
  } from "../../../components/ui/index.ts";
  import type { Option } from "../../../components/ui/index.ts";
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

  /** Maximum status polls (~40 × 1.5s ≈ 60s) before surfacing a timeout. */
  const POLL_MAX_ATTEMPTS = 40;
  const POLL_INTERVAL_MS = 1500;

  type Strategy = "passphrase" | "shamir";
  type Mechanism = "swap" | "in-place";
  type Availability = "quiesced" | "online";

  const strategyOptions: Option<Strategy>[] = [
    { value: "passphrase", label: "Passphrase" },
    { value: "shamir", label: "Shamir Secret Sharing" },
  ];
  const mechanismOptions: Option<Mechanism>[] = [
    { value: "swap", label: "Swap (default)" },
    { value: "in-place", label: "In-place" },
  ];
  const availabilityOptions: Option<Availability>[] = [
    { value: "quiesced", label: "Quiesced (default)" },
    { value: "online", label: "Online" },
  ];

  let strategy = $state<Strategy>("passphrase");
  let passphrase = $state("");
  let threshold = $state("3");
  let total = $state("5");
  let mechanism = $state<Mechanism>("swap");
  let availability = $state<Availability>("quiesced");
  let busy = $state(false);
  let confirming = $state(false);
  let inProgress = $state(false);
  let succeeded = $state(false);
  /** Keyed strategy the tenant barrier reports once the migration completes. */
  let resultStrategy = $state("");
  let pollTimer: ReturnType<typeof setInterval> | null = null;

  // Every opening (or a switch to another tenant) starts a fresh wizard;
  // closing the sheet stops any poll of the previous one.
  $effect(() => {
    if (open && tenantId !== "") {
      untrack(reset);
      return stopPolling;
    }
    return undefined;
  });

  function reset(): void {
    stopPolling();
    strategy = "passphrase";
    passphrase = "";
    threshold = "3";
    total = "5";
    mechanism = "swap";
    availability = "quiesced";
    confirming = false;
    inProgress = false;
    succeeded = false;
    resultStrategy = "";
  }

  /** Checks the form, then asks for confirmation: re-encrypting is irreversible. */
  function submit(event: SubmitEvent): void {
    event.preventDefault();
    if (busy) return;
    if (strategy === "passphrase" && passphrase.trim() === "") {
      showToast("warning", "A passphrase is required.");
      return;
    }
    confirming = true;
  }

  /**
   * Starts the migration on the tenant's dedicated barrier and polls for
   * completion. The server refuses an already-keyed source (409), a tenant
   * that shares the system barrier (403), or invalid options (400).
   */
  async function enable(): Promise<void> {
    const id = tenantId;
    busy = true;
    try {
      // Optional fields are omitted, not undefined (exactOptionalPropertyTypes).
      const req: EnableEncryptionRequest = {
        tenantId: id,
        strategy,
        mechanism,
        availability,
        ...(passphrase.trim() === "" ? {} : { passphrase }),
        ...(strategy === "shamir"
          ? { shamirThreshold: Number(threshold), shamirTotal: Number(total) }
          : {}),
      };
      const resp = await client.seal.enableEncryption(req);
      confirming = false;
      if (resp.status === "migration_started") {
        inProgress = true;
        showToast("info", `Encryption migration started for tenant "${id}".`);
        startPolling(id);
      } else {
        showToast("info", resp.status);
      }
    } catch (err: unknown) {
      confirming = false;
      showToast("error", errorText(err, "Failed to enable encryption"));
    } finally {
      busy = false;
    }
  }

  /**
   * Polls the tenant barrier status until its strategy is keyed. The
   * migration briefly recycles the data plane, so a failed read is retried;
   * after POLL_MAX_ATTEMPTS a timeout is surfaced.
   */
  function startPolling(id: string): void {
    stopPolling();
    let attempts = 0;
    pollTimer = setInterval(() => {
      void (async () => {
        attempts += 1;
        try {
          const s = await client.tenants.barrierStatus(id);
          if (pollTimer === null) return;
          if (s.strategy !== "none" && s.strategy !== "") {
            stopPolling();
            inProgress = false;
            succeeded = true;
            resultStrategy = s.strategy;
            showToast("success", `Encryption enabled for tenant "${id}".`);
            return;
          }
        } catch {
          // Transient failure while the data plane recycles: keep polling.
        }
        if (attempts >= POLL_MAX_ATTEMPTS && pollTimer !== null) {
          stopPolling();
          inProgress = false;
          showToast(
            "error",
            `Timed out waiting for the encryption migration of tenant "${id}" to complete. It may still be running; refresh the tenant barrier status.`,
          );
        }
      })();
    }, POLL_INTERVAL_MS);
  }

  function stopPolling(): void {
    if (pollTimer !== null) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  function done(): void {
    onclose();
    onchanged();
  }
</script>

<Sheet
  {open}
  title="Enable Encryption — {tenantId}"
  description="Re-encrypt all of this tenant's stored data under a new keyed strategy on its dedicated barrier."
  {onclose}
  data-testid="tenant-enable-encryption-wizard"
>
  {#if succeeded}
    <div
      class="flex items-start gap-3"
      role="status"
      data-testid="tenant-enable-encryption-success"
    >
      <CheckCircle class="size-5 shrink-0 text-verdigris" aria-hidden="true" />
      <p class="text-sm text-bone">
        Encryption enabled for tenant <span class="font-mono">{tenantId}</span>. Its dedicated
        barrier now uses the <strong>{resultStrategy}</strong> strategy.
      </p>
    </div>
  {:else if inProgress}
    <div
      class="flex items-start gap-3"
      role="status"
      data-testid="tenant-enable-encryption-progress"
    >
      <span
        class="mt-0.5 size-4 shrink-0 animate-spin rounded-full border-2 border-verdigris border-r-transparent motion-reduce:animate-none"
        aria-hidden="true"
      ></span>
      <p class="text-sm text-bone">
        Migration in progress — re-encrypting tenant <span class="font-mono">{tenantId}</span>'s
        at-rest data. This panel updates automatically when the migration completes.
      </p>
    </div>
  {:else}
    <form
      id="tenant-enable-encryption-form"
      novalidate
      class="flex flex-col gap-4"
      onsubmit={submit}
    >
      <p class="text-sm text-lichen">
        Enable encryption with an online migration. The data plane briefly pauses while the
        migration runs.
      </p>
      <Field id="tenant-enable-strategy-select" label="Target strategy">
        {#snippet control(a)}
          <Select
            {...a}
            bind:value={strategy}
            options={strategyOptions}
            data-testid="tenant-enable-encryption-strategy"
          />
        {/snippet}
      </Field>

      {#if strategy === "passphrase"}
        <Field id="tenant-enable-passphrase-input" label="Passphrase">
          {#snippet control(a)}
            <TextInput
              {...a}
              type="password"
              autocomplete="new-password"
              placeholder="Unseal passphrase"
              bind:value={passphrase}
              data-testid="tenant-enable-encryption-passphrase"
            />
          {/snippet}
        </Field>
      {:else}
        <div class="grid grid-cols-2 gap-4">
          <Field id="tenant-enable-threshold" label="Threshold (M)">
            {#snippet control(a)}
              <TextInput {...a} type="number" min="1" max={total} bind:value={threshold} />
            {/snippet}
          </Field>
          <Field id="tenant-enable-total" label="Total shares (N)">
            {#snippet control(a)}
              <TextInput {...a} type="number" min={threshold} max="10" bind:value={total} />
            {/snippet}
          </Field>
        </div>
        <Field
          id="tenant-enable-shamir-passphrase"
          label="Passphrase (optional)"
          hint="Used to derive the master key."
        >
          {#snippet control(a)}
            <TextInput {...a} type="password" autocomplete="new-password" bind:value={passphrase} />
          {/snippet}
        </Field>
      {/if}

      <div class="grid grid-cols-2 gap-4">
        <Field id="tenant-enable-mechanism" label="Mechanism">
          {#snippet control(a)}
            <Select {...a} bind:value={mechanism} options={mechanismOptions} />
          {/snippet}
        </Field>
        <Field id="tenant-enable-availability" label="Availability">
          {#snippet control(a)}
            <Select {...a} bind:value={availability} options={availabilityOptions} />
          {/snippet}
        </Field>
      </div>
    </form>
  {/if}

  {#snippet footer()}
    <div class="flex w-full justify-end gap-2">
      {#if succeeded}
        <Button variant="primary" onclick={done} data-testid="tenant-enable-encryption-done"
          >Done</Button
        >
      {:else if inProgress}
        <Button variant="ghost" onclick={onclose}>Close</Button>
      {:else}
        <Button variant="ghost" onclick={onclose}>Cancel</Button>
        <Button
          variant="primary"
          type="submit"
          form="tenant-enable-encryption-form"
          icon={Lock}
          {busy}
          data-testid="tenant-enable-encryption-submit">Enable Encryption</Button
        >
      {/if}
    </div>
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirming}
  title="Enable encryption?"
  message="Re-encrypt all of tenant {tenantId}'s stored data under the {strategy} strategy. The data plane pauses while it runs, and the barrier cannot go back to no encryption."
  confirmLabel="Enable encryption"
  danger={false}
  {busy}
  onconfirm={enable}
  data-testid="tenant-enable-encryption-confirm"
/>
