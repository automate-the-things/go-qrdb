<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Change a passphrase-held barrier's passphrase: the master key is wrapped
  again under the new one; stored data is not re-encrypted.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import { Button, Field, TextInput } from "../../../components/ui/index.ts";
  import { sealStore } from "$stores/seal.svelte.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import KeysSection from "./KeysSection.svelte";

  let { client }: { client: Client } = $props();

  let current = $state("");
  let next = $state("");
  let confirm = $state("");
  let soPin = $state("");
  let busy = $state(false);

  const mismatch = $derived(confirm !== "" && next !== confirm);

  async function change(event: SubmitEvent): Promise<void> {
    event.preventDefault();
    if (current === "" || next === "") {
      showToast("warning", "Enter the current and the new passphrase.");
      return;
    }
    if (next !== confirm) {
      showToast("error", "The new passphrases do not match. Enter the same passphrase twice.");
      return;
    }
    if (next.length < 8) {
      showToast("error", "The new passphrase is too short. Use at least 8 characters.");
      return;
    }
    busy = true;
    try {
      await client.seal.changePassphrase(current, next, soPin === "" ? undefined : soPin);
      current = "";
      next = "";
      confirm = "";
      soPin = "";
      showToast("success", "Passphrase changed");
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The passphrase change failed");
    } finally {
      busy = false;
    }
  }
</script>

<KeysSection
  title="Change passphrase"
  description="Wraps the barrier's master key under a new passphrase. Stored data is not re-encrypted."
  data-testid="change-passphrase-card"
>
  <form class="flex flex-col gap-3" onsubmit={(e) => void change(e)}>
    <div class="grid grid-cols-1 gap-3 md:grid-cols-2">
      <Field label="Current passphrase">
        {#snippet control(c)}
          <TextInput {...c} type="password" autocomplete="current-password" bind:value={current} data-testid="cp-current" />
        {/snippet}
      </Field>
      <Field label="New passphrase" hint="At least 8 characters.">
        {#snippet control(c)}
          <TextInput {...c} type="password" autocomplete="new-password" bind:value={next} data-testid="cp-new" />
        {/snippet}
      </Field>
      <Field label="Confirm new passphrase" hint={mismatch ? "This does not match the new passphrase yet." : ""}>
        {#snippet control(c)}
          <TextInput {...c} type="password" autocomplete="new-password" bind:value={confirm} data-testid="cp-confirm" />
        {/snippet}
      </Field>
      <Field label={sealStore.strategy === "shamir" ? "Security Officer PIN" : "Security Officer PIN (once provisioned)"}>
        {#snippet control(c)}
          <TextInput {...c} type="password" autocomplete="off" bind:value={soPin} data-testid="cp-so-pin" />
        {/snippet}
      </Field>
    </div>
    <div class="flex justify-end">
      <Button type="submit" variant="primary" size="sm" {busy} disabled={busy} data-testid="cp-submit">Change passphrase</Button>
    </div>
  </form>
</KeysSection>
