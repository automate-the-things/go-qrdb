<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Configure encryption on a fresh, never-initialized system barrier: a
  passphrase, or a Shamir split to holders enrolled first. The strategy is
  fixed once initialized.
-->
<script lang="ts">
  import type { Client, SealMode } from "@qrdb/sdk";
  import { Lock } from "@lucide/svelte";
  import { Button, Field, SegmentedControl, TextInput } from "../../../components/ui/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import HolderEnrolmentForms from "../../../components/wizard/HolderEnrolmentForms.svelte";

  let { client, onchanged }: { client: Client; onchanged: () => Promise<void> } = $props();

  const modes = [
    { value: "passphrase", label: "Passphrase" },
    { value: "shamir", label: "Shamir Secret Sharing" },
  ] as const;

  let open = $state(false);
  let mode = $state<SealMode>("passphrase");
  let passphrase = $state("");
  let passphraseConfirm = $state("");
  let threshold = $state("3");
  let shares = $state("5");
  let enrolled = $state(0);
  let busy = $state(false);

  const thresholdN = $derived(Number(threshold));
  const sharesN = $derived(Number(shares));
  // Shamir initialization splits the unseal key to exactly the enrolled
  // holders, so every one must be enrolled first.
  const ready = $derived(mode !== "shamir" || (enrolled === sharesN && thresholdN >= 1 && thresholdN <= sharesN));

  async function configure(): Promise<void> {
    // Only the submit button may initialize the barrier, and only once every
    // holder is enrolled: an implicit submit (Enter in a field) must not.
    if (busy || !ready) return;
    if (mode === "passphrase") {
      if (passphrase !== passphraseConfirm) {
        showToast("error", "The passphrases do not match. Enter the same passphrase twice.");
        return;
      }
      if (passphrase.length < 8) {
        showToast("error", "The passphrase is too short. Use at least 8 characters.");
        return;
      }
    }
    busy = true;
    try {
      if (mode === "passphrase") await client.seal.initialize(passphrase);
      else await client.seal.initializeShamir({ threshold: thresholdN, totalShares: sharesN });
      showToast("success", "Encryption configured");
      open = false;
      passphrase = "";
      passphraseConfirm = "";
      await onchanged();
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "Encryption could not be configured");
    } finally {
      busy = false;
    }
  }
</script>

<div class="flex flex-wrap items-center justify-between gap-3">
  <p class="max-w-[80ch] text-sm text-lichen">
    Configure an encryption barrier now. The sealing strategy is fixed once initialized, so choose carefully.
  </p>
  <Button variant={open ? "ghost" : "primary"} size="sm" icon={open ? undefined : Lock} onclick={() => (open = !open)} data-testid="configure-encryption-btn">
    {open ? "Cancel" : "Configure encryption"}
  </Button>
</div>

{#if open}
  <form
    class="flex flex-col gap-4"
    data-testid="configure-encryption-form"
    onsubmit={(e) => {
      e.preventDefault();
      void configure();
    }}
  >
    <SegmentedControl label="Sealing strategy" options={modes} bind:value={mode} data-testid="configure-encryption-mode" />

    {#if mode === "passphrase"}
      <div class="grid max-w-xl grid-cols-1 gap-3 md:grid-cols-2">
        <Field label="New passphrase" hint="At least 8 characters.">
          {#snippet control(c)}
            <TextInput {...c} type="password" autocomplete="new-password" bind:value={passphrase} data-testid="reinit-passphrase" />
          {/snippet}
        </Field>
        <Field label="Confirm passphrase">
          {#snippet control(c)}
            <TextInput {...c} type="password" autocomplete="new-password" bind:value={passphraseConfirm} data-testid="reinit-passphrase-confirm" />
          {/snippet}
        </Field>
      </div>
    {:else}
      <div class="grid max-w-xl grid-cols-2 gap-3">
        <Field label="Threshold (M)">
          {#snippet control(c)}
            <TextInput {...c} type="number" min="1" max={shares} bind:value={threshold} data-testid="reinit-threshold" />
          {/snippet}
        </Field>
        <Field label="Total shares (N)">
          {#snippet control(c)}
            <TextInput {...c} type="number" min={threshold} max="10" bind:value={shares} data-testid="reinit-shares" />
          {/snippet}
        </Field>
      </div>
      <p class="text-sm text-lichen tabular-nums">{threshold} of {shares} shares will be required to unseal.</p>
      <div class="flex flex-col gap-3 border-t border-pewter pt-3" data-testid="shamir-holder-enrolment">
        <p class="max-w-[80ch] text-sm text-lichen">
          Enrol the {shares} share holders the unseal key is split to. Each claims its envelope afterwards
          from the qrdb CLI or the desktop app.
        </p>
        <HolderEnrolmentForms {client} count={sharesN} bind:registeredCount={enrolled} />
      </div>
    {/if}

    <div>
      <Button type="submit" variant="primary" size="sm" {busy} disabled={busy || !ready} data-testid="configure-encryption-submit">
        Configure encryption
      </Button>
    </div>
  </form>
{/if}
