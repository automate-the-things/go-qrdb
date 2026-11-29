<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantEnableEncryption: turn on at-rest encryption for a tenant whose own
  barrier was initialized with strategy "none". The server re-encrypts the
  tenant's data under a new keyed strategy on that barrier (never the system
  barrier); the section polls the barrier status until the strategy changes.
  See docs/seal/enabling-encryption.md.
-->
<script lang="ts">
  import type { Client, EnableEncryptionRequest } from "@qrdb/sdk";
  import { onDestroy } from "svelte";
  import { Button, Field, Select, TextInput, type Option } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";

  let { client, tenantId, onchanged }: { client: Client; tenantId: string; onchanged: () => void } = $props();

  /** Status polls (40 × 1.5 s, about a minute) before reporting a timeout. */
  const MAX_POLLS = 40;

  const strategyOptions: readonly Option[] = [
    { value: "passphrase", label: "Passphrase" },
    { value: "shamir", label: "Shamir secret sharing" },
  ];
  const mechanismOptions: readonly Option[] = [
    { value: "swap", label: "Swap (default)" },
    { value: "in-place", label: "In place" },
  ];
  const availabilityOptions: readonly Option[] = [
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
  let tried = $state(false);
  let phase = $state<"form" | "running" | "done">("form");
  let resultStrategy = $state("");
  let timer: ReturnType<typeof setInterval> | null = null;
  let polls = 0;

  const passphraseError = $derived(strategy === "passphrase" && passphrase.trim() === "" ? "Enter a passphrase." : "");

  function stop(): void {
    if (timer !== null) {
      clearInterval(timer);
      timer = null;
    }
  }

  function poll(): void {
    stop();
    polls = 0;
    timer = setInterval(() => {
      void (async () => {
        polls += 1;
        try {
          const s = await client.tenants.barrierStatus(tenantId);
          if (s.strategy !== "none" && s.strategy !== "") {
            stop();
            resultStrategy = s.strategy;
            phase = "done";
            showToast("success", `Encryption enabled for tenant "${tenantId}".`);
            onchanged();
            return;
          }
        } catch {
          // The data plane recycles during the migration; keep polling.
        }
        if (polls >= MAX_POLLS) {
          stop();
          phase = "form";
          showToast(
            "error",
            `Timed out waiting for the encryption migration of tenant "${tenantId}". It may still be running; refresh the barrier status.`,
          );
        }
      })();
    }, 1500);
  }

  async function submit(e: SubmitEvent): Promise<void> {
    e.preventDefault();
    tried = true;
    if (passphraseError !== "") return;
    busy = true;
    try {
      const req: EnableEncryptionRequest = {
        tenantId,
        strategy: strategy as "passphrase" | "shamir",
        mechanism: mechanism as "swap" | "in-place",
        availability: availability as "quiesced" | "online",
        ...(passphrase.trim() === "" ? {} : { passphrase }),
        ...(strategy === "shamir" ? { shamirThreshold: Number(threshold), shamirTotal: Number(total) } : {}),
      };
      const resp = await client.seal.enableEncryption(req);
      if (resp.status === "migration_started") {
        phase = "running";
        showToast("info", `Encryption migration started for tenant "${tenantId}".`);
        poll();
      } else {
        showToast("info", resp.status);
      }
    } catch (err: unknown) {
      showToast("error", errorText(err, "Encryption was not enabled. Check the barrier strategy and try again."));
    } finally {
      busy = false;
    }
  }

  onDestroy(stop);
</script>

<Panel
  title="Enable encryption"
  description="Re-encrypt this tenant's stored data under a keyed strategy on its own barrier. The data plane pauses briefly."
  data-testid="tenant-enable-encryption-wizard"
>
  {#if phase === "done"}
    <div class="flex flex-col gap-3" data-testid="tenant-enable-encryption-success">
      <p class="text-sm text-bone">
        Encryption enabled for tenant <strong>{tenantId}</strong>. Its barrier now uses the
        <strong>{resultStrategy}</strong> strategy.
      </p>
      <div class="flex justify-end">
        <Button variant="primary" onclick={() => (phase = "form")}>Done</Button>
      </div>
    </div>
  {:else if phase === "running"}
    <p class="text-sm text-bone" role="status" data-testid="tenant-enable-encryption-progress">
      Migration in progress: re-encrypting the data of tenant <strong>{tenantId}</strong>. This section updates when it
      completes.
    </p>
  {:else}
    <form novalidate class="flex flex-col gap-4" onsubmit={(e) => void submit(e)}>
      <Field label="Target strategy">
        {#snippet control(a)}
          <Select {...a} options={strategyOptions} bind:value={strategy} data-testid="tenant-enable-encryption-strategy" />
        {/snippet}
      </Field>
      {#if strategy === "passphrase"}
        <Field label="Passphrase" error={tried ? passphraseError : ""}>
          {#snippet control(a)}
            <TextInput {...a} type="password" autocomplete="new-password" bind:value={passphrase} data-testid="tenant-enable-encryption-passphrase" />
          {/snippet}
        </Field>
      {:else}
        <div class="grid grid-cols-2 gap-3">
          <Field label="Threshold (M)">
            {#snippet control(a)}<TextInput {...a} type="number" min="1" max="10" bind:value={threshold} />{/snippet}
          </Field>
          <Field label="Total shares (N)">
            {#snippet control(a)}<TextInput {...a} type="number" min="1" max="10" bind:value={total} />{/snippet}
          </Field>
        </div>
        <Field label="Passphrase (optional)" hint="Used to derive the master key.">
          {#snippet control(a)}<TextInput {...a} type="password" autocomplete="new-password" bind:value={passphrase} />{/snippet}
        </Field>
      {/if}
      <div class="grid grid-cols-2 gap-3">
        <Field label="Mechanism">
          {#snippet control(a)}<Select {...a} options={mechanismOptions} bind:value={mechanism} />{/snippet}
        </Field>
        <Field label="Availability">
          {#snippet control(a)}<Select {...a} options={availabilityOptions} bind:value={availability} />{/snippet}
        </Field>
      </div>
      <div class="flex justify-end">
        <Button variant="primary" type="submit" busy={busy} data-testid="tenant-enable-encryption-submit">
          Enable encryption
        </Button>
      </div>
    </form>
  {/if}
</Panel>
