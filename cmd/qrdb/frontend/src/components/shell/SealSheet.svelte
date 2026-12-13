<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  The seal sheet, opened from the signet: the active server's seal state in
  words, and the way to the Keys and seal page where it changes.
-->
<script lang="ts">
  import Sheet from "../ui/Sheet.svelte";
  import Button from "../ui/Button.svelte";
  import { sealStore } from "../../stores/seal.svelte.ts";

  let {
    open = $bindable(false),
    canManage,
    onclose,
    onmanage,
  }: {
    open?: boolean;
    /** Whether the caller may open the seal page. */
    canManage: boolean;
    onclose: () => void;
    onmanage: () => void;
  } = $props();

  const strategy = $derived.by((): string => {
    if (!sealStore.known) return "Unknown";
    switch (sealStore.strategy) {
      case "passphrase":
        return "Passphrase";
      case "shamir":
        return "Shamir key shares";
      case "none":
        return "None: the data is not encrypted";
      default:
        return "Not initialised";
    }
  });

  const state = $derived.by((): string => {
    // A server that refuses this account its seal status (403), or one not
    // read yet, has no known state: never show another server's (#2331).
    if (!sealStore.known) return "Seal state unknown: this account cannot read it.";
    if (!sealStore.sealed) return "Unsealed: the data is readable.";
    if (sealStore.strategy === "shamir" && sealStore.sharesProvided > 0) {
      return `Unseal in progress: ${sealStore.sharesProvided} of ${sealStore.sharesRequired} shares received.`;
    }
    return "Sealed: nothing can be read until it is unsealed.";
  });
</script>

<Sheet bind:open title="Seal" description={state} {onclose} data-testid="seal-sheet">
  <dl class="grid grid-cols-[auto_1fr] gap-x-4 gap-y-2 text-sm">
    <dt class="text-lichen">Strategy</dt>
    <dd class="text-bone">{strategy}</dd>
    {#if sealStore.known && sealStore.strategy === "shamir"}
      <dt class="text-lichen">Shares</dt>
      <dd class="tabular text-bone">
        {sealStore.sharesRequired} of {sealStore.sharesTotal} needed to unseal
      </dd>
    {/if}
  </dl>
  {#snippet footer()}
    {#if canManage}
      <Button variant="primary" onclick={onmanage} data-testid="seal-sheet-manage"
        >Open Keys and seal</Button
      >
    {/if}
  {/snippet}
</Sheet>
